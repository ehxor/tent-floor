"""Shift Change has two ways to go wrong that nobody would notice for a while:
posting about nothing (or posting twice), and posting something the radio never
said. These tests pin down the scoring that decides whether to post, the
validation that keeps the model to what it was shown, and the bookkeeping that
makes each shift happen exactly once.
"""

import json
import sys
import threading
import time
import unittest
import unittest.mock
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import events
import outputs
import shift_change
from store import Store

TZ = ZoneInfo("America/Vancouver")
GROUP = "vancouver-island"
STREAM = "Mid Island"


def local(text):
    return datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=TZ).timestamp()


def at(event, epoch):
    event["ts"] = shift_change._iso(epoch)
    return event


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
        self.cfg = shift_change.parse_config({"enabled": True})
        self.start = local("2026-10-25 19:00")
        self.end = local("2026-10-26 07:00")
        self._saved = shift_change.LLM_BACKOFF_S
        shift_change.LLM_BACKOFF_S = (0, 0)

    def tearDown(self):
        shift_change.LLM_BACKOFF_S = self._saved

    def add(self, event, epoch):
        self.log.append(at(event, epoch), now=epoch)
        return event

    def radio(self, text, epoch, stream=STREAM):
        return self.add(events.transcript(GROUP, stream, text, 3.0), epoch)

    def page(self, unit, epoch):
        return self.add(events.tone_page(GROUP, STREAM, {
            "tone_a": 600.0, "tone_b": 700.0, "key": f"{unit}-key", "unit": unit}),
            epoch)

    def cad(self, call_type, units, epoch):
        return self.add(events.poller(GROUP, {
            "type": "new_incident", "incident_id": f"i{epoch}",
            "call_type": call_type, "address": "Main St",
            "unit_list": [{"id": u} for u in units]}, call_type, call_type), epoch)

    def working_fire(self, epoch):
        """A cluster that should clear the default threshold."""
        self.page("Cedar Fire", epoch)
        self.page("Cranberry Fire", epoch + 30)
        return [self.radio("Cedar Fire, structure fire, fully involved", epoch + 60),
                self.radio("Engine 1 on scene, working fire", epoch + 400)]


class BoundaryTests(unittest.TestCase):
    times = [(7, 0), (19, 0)]

    def test_latest_and_previous(self):
        now = local("2026-10-26 10:15")
        end = shift_change.latest_boundary(now, self.times, TZ)
        self.assertEqual(end, local("2026-10-26 07:00"))
        self.assertEqual(shift_change.previous_boundary(end, self.times, TZ),
                         local("2026-10-25 19:00"))
        self.assertEqual(shift_change.next_boundary(now, self.times, TZ),
                         local("2026-10-26 19:00"))

    def test_dst_night_is_thirteen_hours(self):
        # BC stopped changing its clocks in 2026 (permanent UTC-7), so DST
        # handling is checked against a zone that still falls back: Los
        # Angeles goes back at 02:00 on 2026-11-01.
        la = ZoneInfo("America/Los_Angeles")
        end = datetime(2026, 11, 1, 7, 0, tzinfo=la).timestamp()
        start = shift_change.previous_boundary(end, self.times, la)
        self.assertEqual(start, datetime(2026, 10, 31, 19, 0, tzinfo=la).timestamp())
        self.assertEqual(end - start, 13 * 3600)


class ScoringTests(Base):
    def shift(self):
        return [e for _, e in self.log.window(
            self.start, self.end, GROUP, STREAM, shift_change.SOURCE_TYPES)]

    def test_quiet_shift_has_no_candidates(self):
        self.radio("Medic 3 clear", self.start + 3600)
        self.page("Cedar Fire", self.start + 7200)
        self.assertEqual(shift_change.candidates(
            self.shift(), self.cfg["keywords"], self.cfg["min_score"]), [])

    def test_working_fire_is_a_candidate(self):
        self.working_fire(self.start + 3600)
        found = shift_change.candidates(
            self.shift(), self.cfg["keywords"], self.cfg["min_score"])
        self.assertEqual(len(found), 1)
        score, reasons, _ = found[0]
        self.assertGreaterEqual(score, self.cfg["min_score"])
        self.assertTrue(any("structure fire" in r for r in reasons))

    def test_group_cad_alone_is_not_this_streams_candidate(self):
        # A big CAD call belongs to the group; without radio on this stream it
        # would otherwise be reported once per stream in the group.
        self.cad("Structure Fire", ["E1", "E2", "L1", "M1"], self.start + 3600)
        self.assertEqual(shift_change.candidates(
            self.shift(), self.cfg["keywords"], self.cfg["min_score"]), [])

    def test_window_excludes_other_streams_and_other_shifts(self):
        self.radio("in", self.start + 60)
        self.radio("other stream", self.start + 60, stream="Comox Valley")
        self.radio("before", self.start - 60)
        self.radio("at end", self.end)
        self.assertEqual([e["data"]["text"] for e in self.shift()], ["in"])

    def test_quiet_gap_splits_clusters(self):
        self.radio("a", self.start + 60)
        self.radio("b", self.start + 60 + shift_change.CLUSTER_GAP_S - 1)
        self.radio("c", self.start + 120 + 2 * shift_change.CLUSTER_GAP_S)
        self.assertEqual([len(c) for c in shift_change.cluster(self.shift())], [2, 1])


class SummarizeTests(Base):
    def summarize(self, summarizer, **kwargs):
        return shift_change.summarize_shift(
            self.log, GROUP, STREAM, self.start, self.end, self.cfg, summarizer,
            **kwargs)

    def test_items_carry_cited_events_and_their_times(self):
        lines = self.working_fire(self.start + 3600)
        fake = FakeSummarizer([{"items": [{
            "title": "Structure fire", "location": "Cedar", "units": ["Cedar Fire"],
            "summary": "Fully involved.", "evidence": ["E3", "E4"]}]}])
        event, error = self.summarize(fake)
        self.assertIsNone(error)
        item, = event["data"]["items"]
        self.assertEqual(item["evidence"], sorted(e["id"] for e in lines))
        self.assertEqual(item["start"], lines[0]["ts"][:19] + "Z")
        self.assertFalse(event["data"]["fallback"])
        self.assertEqual(event["type"], events.SHIFT_SUMMARY)
        self.assertEqual(event["tier"], events.TIER_SENSITIVE)
        self.assertIn("Structure fire", event["render"]["discord"])

    def test_item_citing_nothing_real_is_dropped(self):
        self.working_fire(self.start + 3600)
        fake = FakeSummarizer([{"items": [
            {"title": "Invented", "location": "", "units": [], "summary": "",
             "evidence": ["E99"]},
            {"title": "Real", "location": "", "units": [], "summary": "",
             "evidence": ["E3", "E404"]}]}])
        event, _ = self.summarize(fake)
        self.assertEqual([i["title"] for i in event["data"]["items"]], ["Real"])
        self.assertEqual(len(event["data"]["items"][0]["evidence"]), 1)

    def test_model_judging_nothing_major_posts_nothing(self):
        self.working_fire(self.start + 3600)
        event, error = self.summarize(FakeSummarizer([{"items": []}]))
        self.assertIsNone(event)
        self.assertIsNone(error)

    def test_quiet_shift_never_calls_the_model(self):
        fake = FakeSummarizer([])
        self.assertEqual(self.summarize(fake), (None, None))
        self.assertEqual(fake.prompts, [])

    def test_retryable_failure_is_retried(self):
        self.working_fire(self.start + 3600)
        ok = {"items": [{"title": "Fire", "location": "", "units": [],
                         "summary": "", "evidence": ["E3"]}]}
        fake = FakeSummarizer([shift_change.SummarizerError("HTTP 503"), ok])
        event, error = self.summarize(fake, wait=lambda s: False)
        self.assertIsNone(error)
        self.assertFalse(event["data"]["fallback"])
        self.assertEqual(len(fake.prompts), 2)

    def test_permanent_failure_falls_back_at_once(self):
        self.working_fire(self.start + 3600)
        fake = FakeSummarizer([shift_change.SummarizerError("HTTP 401", retryable=False)])
        event, error = self.summarize(fake, wait=lambda s: False)
        self.assertIsNotNone(error)
        self.assertEqual(len(fake.prompts), 1)
        self.assertTrue(event["data"]["fallback"])
        self.assertIn("HTTP 401", event["render"]["discord"])
        self.assertEqual(len(event["data"]["items"]), 1)

    def test_out_of_credit_is_not_retried(self):
        # OpenAI answers an exhausted account with 429, like a rate limit.
        # Treating it as one waited out the whole backoff before falling back.
        import io, json, urllib.error
        # The body OpenAI actually returns for a prepaid balance at zero.
        body = json.dumps({"error": {"type": "insufficient_quota",
                                     "code": "credit_balance_exhausted",
                                     "message": "no credits"}}).encode()
        quota = urllib.error.HTTPError("u", 429, "Too Many Requests", {},
                                       io.BytesIO(body))
        limited = urllib.error.HTTPError(
            "u", 429, "Too Many Requests", {}, io.BytesIO(json.dumps(
                {"error": {"code": "rate_limit_exceeded"}}).encode()))
        summarizer = shift_change.OpenAISummarizer("key")
        for error, retryable in ((quota, False), (limited, True)):
            with unittest.mock.patch("urllib.request.urlopen", side_effect=error):
                with self.assertRaises(shift_change.SummarizerError) as ctx:
                    summarizer.complete("prompt")
            self.assertEqual(ctx.exception.retryable, retryable)

    def fallback_pair(self, primary, fallback):
        first, second = FakeSummarizer(primary), FakeSummarizer(fallback)
        first.model, second.model = "hosted", "local"
        return first, second, shift_change.FallbackSummarizer(first, second)

    def test_failed_primary_falls_back_to_the_local_model(self):
        self.working_fire(self.start + 3600)
        ok = {"items": [{"title": "Fire", "location": "", "units": [],
                         "summary": "", "evidence": ["E3"]}]}
        for failure in (shift_change.SummarizerError("TimeoutError: timed out"),
                        shift_change.SummarizerError("HTTP 401", retryable=False)):
            first, second, both = self.fallback_pair([failure], [ok])
            event, error = self.summarize(both, wait=lambda s: False)
            self.assertIsNone(error)
            self.assertFalse(event["data"]["fallback"])
            self.assertEqual(event["data"]["model"], "local")
            self.assertEqual((len(first.prompts), len(second.prompts)), (1, 1))

    def test_working_primary_never_calls_the_fallback(self):
        self.working_fire(self.start + 3600)
        ok = {"items": [{"title": "Fire", "location": "", "units": [],
                         "summary": "", "evidence": ["E3"]}]}
        first, second, both = self.fallback_pair([ok], [])
        event, _ = self.summarize(both)
        self.assertEqual(event["data"]["model"], "hosted")
        self.assertEqual(second.prompts, [])

    def test_both_failing_falls_back_to_the_scores(self):
        self.working_fire(self.start + 3600)
        _, _, both = self.fallback_pair(
            [shift_change.SummarizerError("HTTP 429")],
            [shift_change.SummarizerError("connection refused", retryable=False)])
        event, error = self.summarize(both, wait=lambda s: False)
        self.assertIn("HTTP 429", str(error))
        self.assertIn("connection refused", str(error))
        self.assertTrue(event["data"]["fallback"])

    def test_no_key_still_posts_the_fallback(self):
        self.working_fire(self.start + 3600)
        event, error = self.summarize(None)
        self.assertIsNone(error)
        self.assertEqual(event["data"]["fallback_reason"], "no API key configured")

    def test_rerun_produces_the_same_id(self):
        self.working_fire(self.start + 3600)
        first, _ = self.summarize(None)
        second, _ = self.summarize(None)
        self.assertEqual(first["id"], second["id"])
        self.assertEqual(self.log.append(first), self.log.append(second))

    def test_render_fits_discord(self):
        for hour in range(11):
            self.working_fire(self.start + hour * 3600 + 60)
        item = {"title": "T" * 100, "location": "L" * 100, "units": ["U" * 50],
                "summary": "S" * 500}
        refs = [f"E{4 * h + 3}" for h in range(11)]
        fake = FakeSummarizer([{"items": [dict(item, evidence=[r]) for r in refs]}])
        event, _ = self.summarize(fake)
        self.assertEqual(len(event["data"]["items"]), 11)
        self.assertLessEqual(len(event["render"]["discord"]), shift_change.DISCORD_LIMIT)
        self.assertIn("more", event["render"]["discord"])


class SummarizerConfigTests(unittest.TestCase):
    def cfg(self, **openai):
        return shift_change.parse_config({"enabled": True, "openai": openai})

    def test_openai_needs_a_key(self):
        self.assertIsNone(shift_change.make_summarizer(self.cfg()))
        self.assertIsNotNone(shift_change.make_summarizer(self.cfg(api_key="k")))

    def test_local_server_needs_none(self):
        summarizer = shift_change.make_summarizer(
            self.cfg(base_url="http://llm.lan:11434/v1", model="qwen3.8-shift"))
        self.assertEqual(summarizer.url, "http://llm.lan:11434/v1/chat/completions")
        self.assertEqual(summarizer.timeout, shift_change.LLM_TIMEOUT_S)

    def test_fallback_wraps_the_primary(self):
        cfg = shift_change.parse_config({
            "enabled": True,
            "openai": {"base_url": "https://llm.example.com/v1", "api_key": "k"},
            "fallback": {"base_url": "http://llm.lan:11434/v1", "model": "gemma"}})
        summarizer = shift_change.make_summarizer(cfg)
        self.assertIsInstance(summarizer, shift_change.FallbackSummarizer)
        self.assertEqual(summarizer.fallback.model, "gemma")
        self.assertIsNone(self.cfg(api_key="k")["fallback"])

    def test_timeout_is_configurable(self):
        summarizer = shift_change.make_summarizer(
            self.cfg(base_url="http://llm.lan:11434/v1", timeout_s=600))
        self.assertEqual(summarizer.timeout, 600)

    def _sent_max_tokens(self, cfg):
        """The max_tokens a summarizer built from `cfg` sends, or None."""
        import io
        sent = []
        body = json.dumps({"choices": [{"finish_reason": "stop",
                                        "message": {"content": "{}"}}]})

        def urlopen(req, timeout):
            sent.append(json.loads(req.data))
            return io.BytesIO(body.encode())

        summarizer = shift_change.make_summarizer(cfg)
        with unittest.mock.patch("urllib.request.urlopen", side_effect=urlopen):
            summarizer.complete("prompt")
        return sent[-1].get("max_tokens")

    def test_max_tokens_caps_a_local_model_by_default(self):
        # A model stuck repeating itself should fail long before the timeout.
        self.assertEqual(
            self._sent_max_tokens(self.cfg(base_url="http://llm.lan:11434/v1")),
            shift_change.MAX_TOKENS)

    def test_max_tokens_not_sent_to_openai_by_default(self):
        # OpenAI's reasoning models reject max_tokens outright.
        self.assertIsNone(self._sent_max_tokens(self.cfg(api_key="k")))

    def test_max_tokens_is_configurable(self):
        self.assertEqual(self._sent_max_tokens(
            self.cfg(base_url="http://llm.lan:11434/v1", max_tokens=800)), 800)
        self.assertIsNone(self._sent_max_tokens(
            self.cfg(base_url="http://llm.lan:11434/v1", max_tokens=None)))

    def test_fallback_gets_its_own_max_tokens(self):
        cfg = shift_change.parse_config({
            "enabled": True,
            "openai": {"base_url": "http://a.lan:11434/v1", "max_tokens": 900},
            "fallback": {"base_url": "http://b.lan:11434/v1"}})
        summarizer = shift_change.make_summarizer(cfg)
        self.assertEqual(summarizer.primary.max_tokens, 900)
        self.assertEqual(summarizer.fallback.max_tokens, shift_change.MAX_TOKENS)

    def test_truncated_answer_names_the_limit(self):
        import io
        body = json.dumps({"choices": [{"finish_reason": "length",
                                        "message": {"content": '{"items": ['}}]})
        summarizer = shift_change.OpenAISummarizer(
            "", base_url="http://llm.lan:11434/v1", max_tokens=1500)
        with unittest.mock.patch("urllib.request.urlopen",
                                 return_value=io.BytesIO(body.encode())):
            with self.assertRaises(shift_change.SummarizerError) as caught:
                summarizer.complete("prompt")
        self.assertIn("max_tokens 1500", str(caught.exception))
        self.assertFalse(caught.exception.retryable)

    def test_no_key_sends_no_authorization_header(self):
        sent = []

        def urlopen(req, timeout):
            sent.append(req)
            raise urllib.error.URLError("stop here")

        import urllib.error
        for key, expected in (("", None), ("k", "Bearer k")):
            summarizer = shift_change.OpenAISummarizer(
                key, base_url="http://llm.lan:11434/v1")
            with unittest.mock.patch("urllib.request.urlopen", side_effect=urlopen):
                with self.assertRaises(shift_change.SummarizerError):
                    summarizer.complete("prompt")
            self.assertEqual(sent[-1].get_header("Authorization"), expected)

    def _answer(self, content):
        """complete() against an endpoint that answers `content`, and the
        request it was sent."""
        import io
        sent = []
        body = json.dumps({"choices": [{"finish_reason": "stop",
                                        "message": {"content": content}}]})

        def urlopen(req, timeout):
            sent.append(json.loads(req.data))
            return io.BytesIO(body.encode())

        summarizer = shift_change.OpenAISummarizer("k")
        with unittest.mock.patch("urllib.request.urlopen", side_effect=urlopen):
            return summarizer.complete("prompt"), sent[0]

    def test_the_schema_is_asked_for_in_the_prompt_too(self):
        # An endpoint that drops response_format still sees what to answer in.
        _, payload = self._answer('{"items": []}')
        system = payload["messages"][0]["content"]
        self.assertIn("Respond with only a JSON object", system)
        self.assertIn(json.dumps(shift_change.RESPONSE_SCHEMA), system)
        self.assertIn("json_schema", payload["response_format"]["type"])

    def test_a_fenced_answer_is_parsed(self):
        response, _ = self._answer('```json\n{"items": []}\n```')
        self.assertEqual(response, {"items": []})

    def test_a_markdown_answer_is_still_not_json(self):
        with self.assertRaisesRegex(shift_change.SummarizerError, "not JSON"):
            self._answer("**Title:** Traffic collision\n\n**Evidence:** E1")


class SchedulerTests(Base):
    def scheduler(self, now, summarizer=None):
        self.emitted = []
        stop = threading.Event()
        self.addCleanup(stop.set)
        return shift_change.ShiftScheduler(
            self.log, self.store.kv, [(GROUP, STREAM, self.emitted.append)],
            self.cfg, summarizer, stop, clock=lambda: now)

    def test_each_shift_runs_once(self):
        self.working_fire(self.start + 3600)
        now = self.end + shift_change.SETTLE_S + 60
        self.assertEqual(self.scheduler(now).run_due(), 1)
        # A restart: a fresh scheduler, the same store.
        self.assertEqual(self.scheduler(now).run_due(), 0)

    def test_waits_for_the_settle_period(self):
        self.working_fire(self.end - 3600)
        self.scheduler(self.end + 5).run_due()
        # The shift that just ended has not settled, so the latest one due is
        # the shift before it, which was empty.
        self.assertEqual(self.emitted, [])
        self.assertEqual(self.store.kv.get(shift_change.KV_NS, f"{GROUP}/{STREAM}"),
                         self.start)

    def test_too_late_is_skipped_but_marked_done(self):
        self.working_fire(self.start + 3600)
        now = self.end + shift_change.MAX_LATE_S + shift_change.SETTLE_S + 60
        self.assertEqual(self.scheduler(now).run_due(), 0)
        self.assertEqual(self.store.kv.get(shift_change.KV_NS, f"{GROUP}/{STREAM}"),
                         self.end)


class DiscordOnlyTests(unittest.TestCase):
    def test_feed_worker_skips_shift_summaries(self):
        store = Store(":memory:")
        received = []

        class Feed:
            kind = "feed"
            excluded_types = outputs.FeedDestination.excluded_types

            def deliver(self, event):
                received.append(event["type"])

        stop = threading.Event()
        worker = outputs.OutputWorker(store.events, Feed(), GROUP, stop)
        worker.start()
        try:
            time.sleep(0.1)   # let it seed its cursor at the head
            summary = events.envelope(events.SHIFT_SUMMARY, {}, GROUP, stream=STREAM)
            store.events.append(summary)
            store.events.append(events.transcript(GROUP, STREAM, "after", 1.0))
            worker.notify()
            deadline = time.time() + 5
            while not received and time.time() < deadline:
                time.sleep(0.02)
        finally:
            stop.set()
            worker.notify()
        self.assertEqual(received, [events.TRANSCRIPT_FINAL])
        self.assertNotIn(events.SHIFT_SUMMARY, outputs.DiscordDestination.excluded_types)


if __name__ == "__main__":
    unittest.main()
