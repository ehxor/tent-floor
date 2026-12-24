"""Incident summaries go wrong in the same ways as Shift Change: posting twice,
posting about the wrong thing, or posting something nothing said. These tests
pin down what the model is shown for an incident, the validation that keeps it
to that, and the cursor that makes each clear summarised exactly once.
"""

import sys
import threading
import unittest
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import events
import incident_summary
import outputs
import shift_change
from store import Store

TZ = ZoneInfo("America/Vancouver")
GROUP = "vancouver-island"
STREAMS = ["Mid Island", "Cowichan Valley"]
T0 = 1793800000.0   # 2026-11-04, mid-afternoon


class FakeSummarizer:
    model = "fake-model"

    def __init__(self, responses):
        self.responses = list(responses)
        self.prompts = []

    def complete(self, prompt):
        self.prompts.append(prompt)
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


class Base(unittest.TestCase):
    def setUp(self):
        self.store = Store(":memory:")
        self.log = self.store.events
        self._saved = incident_summary.LLM_BACKOFF_S
        incident_summary.LLM_BACKOFF_S = (0,)

    def tearDown(self):
        incident_summary.LLM_BACKOFF_S = self._saved

    def add(self, event, epoch):
        event["ts"] = shift_change._iso(epoch)
        self.log.append(event, now=epoch)
        return event

    def pp(self, kind, epoch, incident_id="2172403", **data):
        payload = {"type": kind, "incident_id": incident_id,
                   "call_type": "Traffic Collision",
                   "address": "STATION ST, DUNCAN, BC"}
        payload.update(data)
        return self.add(events.poller(GROUP, payload, f"{kind} {incident_id}",
                                      f"{kind} {incident_id}"), epoch)

    def radio(self, text, epoch, stream="Cowichan Valley"):
        return self.add(events.transcript(GROUP, stream, text, 3.0), epoch)

    def collision(self):
        """An incident with one related and one unrelated transmission."""
        self.pp("new_incident", T0, units="137AD",
                unit_list=[{"id": "137AD", "status": "DP"}])
        self.radio("North Cowichan Fire, MVI, Station Street", T0 + 30)
        self.radio("Cedar Fire, medical, Blue Jay Way", T0 + 60, stream="Mid Island")
        self.pp("unit_added", T0 + 600, unit_id="152A2D", status="AK")
        return self.pp("incident_cleared", T0 + 1080)

    def ok(self, evidence=("E1", "E4")):
        return {"title": "Collision on Station St, Duncan",
                "units": ["137AD", "North Cowichan Fire"],
                "summary": "Two ambulances and fire attended.",
                "evidence": list(evidence)}

    def summarize(self, cleared, summarizer):
        return incident_summary.summarize_incident(
            self.log, GROUP, STREAMS, cleared, summarizer, TZ, wait=lambda s: False)


class GatherTests(Base):
    def test_incident_cad_and_the_groups_radio_while_open(self):
        cleared = self.collision()
        self.pp("new_incident", T0 + 100, incident_id="other")
        self.radio("long before", T0 - 3600)
        self.add(events.transcript("interior", "Kamloops", "on another group", 3.0),
                 T0 + 30)
        self.radio("on a stream not in this group", T0 + 40, stream="Kamloops")
        cad, radio, opened = incident_summary.gather(self.log, GROUP, STREAMS, cleared)
        self.assertEqual([e["type"] for e in cad],
                         [events.CAD_INCIDENT_NEW, events.CAD_UNIT_ADDED,
                          events.CAD_INCIDENT_CLEARED])
        self.assertEqual(opened, T0)
        self.assertEqual([e["data"]["text"] for e in radio],
                         ["North Cowichan Fire, MVI, Station Street",
                          "Cedar Fire, medical, Blue Jay Way"])

    def test_prompt_lists_cad_first_and_names_each_stream(self):
        cleared = self.collision()
        cad, radio, _ = incident_summary.gather(self.log, GROUP, STREAMS, cleared)
        prompt, refs = incident_summary.build_prompt(cleared, cad, radio, TZ)
        self.assertEqual([refs[f"E{i}"]["type"] for i in (1, 2, 3)],
                         [events.CAD_INCIDENT_NEW, events.CAD_UNIT_ADDED,
                          events.CAD_INCIDENT_CLEARED])
        self.assertIn('E4 ', prompt)
        self.assertIn('Cowichan Valley radio: "North Cowichan Fire', prompt)

    def test_radio_past_the_budget_is_cut_but_cad_never_is(self):
        cleared = self.collision()
        cad, radio, _ = incident_summary.gather(self.log, GROUP, STREAMS, cleared)
        radio = radio * 2000
        prompt, refs = incident_summary.build_prompt(cleared, cad, radio, TZ)
        self.assertLess(len(prompt), shift_change.MAX_PROMPT_CHARS + 200)
        self.assertIn("left out for length", prompt)
        self.assertEqual(refs["E3"]["type"], events.CAD_INCIDENT_CLEARED)


class SummarizeTests(Base):
    def test_summary_cites_events_and_takes_times_from_cad(self):
        cleared = self.collision()
        event, error = self.summarize(cleared, FakeSummarizer([self.ok()]))
        self.assertIsNone(error)
        self.assertEqual(event["type"], events.INCIDENT_SUMMARY)
        self.assertEqual(event["tier"], events.TIER_SENSITIVE)
        self.assertEqual(event["group"], GROUP)
        self.assertEqual(event["data"]["opened"], shift_change._iso(T0))
        self.assertEqual(event["data"]["cleared"], cleared["ts"][:19] + "Z")
        self.assertEqual(event["data"]["radio_cited"], 1)
        self.assertEqual(len(event["data"]["evidence"]), 2)
        self.assertIn("Incident closed: Collision on Station St", event["render"]["discord"])
        self.assertIn("STATION ST, DUNCAN, BC", event["render"]["discord"])
        self.assertIn("(18m00s)", event["render"]["discord"])

    def test_no_units_from_the_model_uses_the_cad_units(self):
        cleared = self.collision()
        event, _ = self.summarize(cleared, FakeSummarizer([dict(self.ok(), units=[])]))
        self.assertEqual(event["data"]["units"], ["137AD", "152A2D"])

    def test_citing_nothing_real_posts_nothing(self):
        cleared = self.collision()
        event, error = self.summarize(cleared, FakeSummarizer([self.ok(["E99"])]))
        self.assertIsNone(event)
        self.assertFalse(error.retryable)

    def test_failure_is_retried_then_given_up_without_a_fallback(self):
        cleared = self.collision()
        fake = FakeSummarizer([shift_change.SummarizerError("HTTP 503"),
                               shift_change.SummarizerError("HTTP 503")])
        event, error = self.summarize(cleared, fake)
        self.assertIsNone(event)
        self.assertIn("HTTP 503", str(error))
        self.assertEqual(len(fake.prompts), 1 + len(incident_summary.LLM_BACKOFF_S))

    def test_rerun_produces_the_same_id(self):
        cleared = self.collision()
        first, _ = self.summarize(cleared, FakeSummarizer([self.ok()]))
        second, _ = self.summarize(cleared, FakeSummarizer([self.ok()]))
        self.assertEqual(first["id"], second["id"])

    def test_render_fits_discord(self):
        cleared = self.collision()
        long = dict(self.ok(), title="T" * 200, summary="S" * 5000, units=["U" * 60] * 20)
        event, _ = self.summarize(cleared, FakeSummarizer([long]))
        self.assertLessEqual(len(event["render"]["discord"]), shift_change.DISCORD_LIMIT)


class WorkerTests(Base):
    def worker(self, now, summarizer, targets=None):
        self.emitted = []
        stop = threading.Event()
        self.addCleanup(stop.set)
        targets = targets or {GROUP: (STREAMS, self.emitted.append)}
        return incident_summary.IncidentSummaryWorker(
            self.log, self.store.kv, targets, {"timezone": TZ.key}, summarizer,
            stop, clock=lambda: now)

    def start_cursor(self):
        """The worker's first start, before anything happened."""
        self.worker(T0 - 60, FakeSummarizer([])).run_due()

    def test_each_clear_is_summarised_once(self):
        self.start_cursor()
        self.collision()
        now = T0 + 1080 + incident_summary.SETTLE_S + 1
        self.assertEqual(self.worker(now, FakeSummarizer([self.ok()])).run_due(), 1)
        # A restart: a fresh worker, the same store.
        fake = FakeSummarizer([])
        self.assertEqual(self.worker(now, fake).run_due(), 0)
        self.assertEqual(fake.prompts, [])

    def test_first_start_does_not_backfill(self):
        self.collision()
        fake = FakeSummarizer([])
        self.assertEqual(self.worker(T0 + 1300, fake).run_due(), 0)
        self.assertEqual(fake.prompts, [])

    def test_waits_for_the_settle_period(self):
        self.start_cursor()
        self.collision()
        fake = FakeSummarizer([self.ok()])
        self.assertEqual(self.worker(T0 + 1085, fake).run_due(), 0)
        self.assertEqual(fake.prompts, [])
        self.assertEqual(self.worker(T0 + 1300, fake).run_due(), 1)

    def test_too_late_is_skipped(self):
        self.start_cursor()
        self.collision()
        fake = FakeSummarizer([])
        now = T0 + 1080 + incident_summary.MAX_LATE_S + 1
        self.assertEqual(self.worker(now, fake).run_due(), 0)
        self.assertEqual(fake.prompts, [])

    def test_other_groups_are_passed_over(self):
        self.start_cursor()
        self.collision()
        fake = FakeSummarizer([])
        worker = self.worker(T0 + 1300, fake, targets={"interior": ([], print)})
        self.assertEqual(worker.run_due(), 0)
        self.assertEqual(fake.prompts, [])

    def test_failure_moves_on_and_reports(self):
        self.start_cursor()
        self.collision()
        health = events.PollerHealth("incident_summary", target="llm")
        worker = self.worker(T0 + 1300, FakeSummarizer(
            [shift_change.SummarizerError("HTTP 401", retryable=False)]))
        worker.health = health
        self.assertEqual(worker.run_due(), 0)
        self.assertTrue(health.failing)
        self.assertEqual(self.worker(T0 + 1300, FakeSummarizer([])).run_due(), 0)


class ConfigTests(unittest.TestCase):
    def test_disabled_by_default(self):
        self.assertIsNone(incident_summary.parse_config(None))

    def test_no_local_fallback(self):
        cfg = incident_summary.parse_config({
            "enabled": True,
            "openai": {"base_url": "https://llm.example.com/v1", "api_key": "k"},
            "fallback": {"base_url": "http://llm.lan:11434/v1"}})
        summarizer = incident_summary.make_summarizer(cfg)
        self.assertIsInstance(summarizer, shift_change.OpenAISummarizer)
        self.assertEqual(summarizer.timeout, incident_summary.LLM_TIMEOUT_S)
        self.assertEqual(summarizer.schema, incident_summary.RESPONSE_SCHEMA)

    def test_local_endpoint_gets_max_tokens(self):
        cfg = incident_summary.parse_config({
            "enabled": True, "openai": {"base_url": "http://llm.lan:11434/v1"}})
        summarizer = incident_summary.make_summarizer(cfg)
        self.assertEqual(summarizer.max_tokens, shift_change.MAX_TOKENS)

    def test_feed_does_not_get_them(self):
        self.assertIn(events.INCIDENT_SUMMARY, outputs.FeedDestination.excluded_types)


if __name__ == "__main__":
    unittest.main()
