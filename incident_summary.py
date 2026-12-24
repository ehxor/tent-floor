#!/usr/bin/env python3
"""
incident_summary.py — a summary of each PulsePoint incident once it clears.

When a PulsePoint incident drops out of the feed (`cad.incident.cleared`), the
group's Discord gets one `incident.summary` event: what it was, where, which
units, how long it was open, and anything the region's scanner streams said
about it while it was.

The model sees the incident's own CAD lines, which are authoritative, and every
transcript and tone page the group's streams heard while it was open, most of
which are about something else. As with Shift Change, every summary must cite
the lines it rests on, and times come from the CAD events, never the model.

There is deliberately no local-model fallback. The local model shares the GPU
with transcription, and an incident summary is not worth slowing whisper down
for. If the endpoint is still failing after a short retry, the incident goes
unsummarised: the CLEARED line has already been posted, so nothing is lost
that was not already said.

The worker reads the event log from a cursor kept in the kv table, so a restart
neither repeats a summary nor forgets an incident that cleared while it was
down — up to MAX_LATE_S, past which a late summary is skipped instead.

Dry run against the live database, which writes and sends nothing:

    python incident_summary.py --config config.json            # latest clear
    python incident_summary.py -c config.json --recent 5
    python incident_summary.py -c config.json --incident 2172403

See docs/architecture.md.

Requirements:
    None (stdlib only)
"""

import argparse
import json
import os
import threading
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import events
import shift_change
from shift_change import SummarizerError, event_epoch, _iso

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
KV_NS = "incident_summary"

# Wait this long after a clear before summarising, so the last transmissions
# about it have been transcribed and appended.
SETTLE_S = 120

# A clear older than this when the worker gets to it (the scanner was down) is
# skipped rather than posted late.
MAX_LATE_S = 3600

# How far back to look for the incident's CAD events. Longer than any
# collision stays open; an incident older than this is summarised from what is
# left in the window.
MAX_INCIDENT_S = 6 * 3600

# Radio from this long before the incident was created: the first page and
# dispatch often go out before PulsePoint shows the call.
LEAD_S = 120

# Shorter than Shift Change's backoff: an incident summary is worth a few
# minutes of retrying, not the best part of ten, and every retry holds up the
# incidents queued behind it.
LLM_BACKOFF_S = (30, 90)

# Sized for a 14b model on the LAN Ollama box (marvin, a Radeon 680M iGPU),
# which takes about three minutes for a prompt at MAX_PROMPT_CHARS.
LLM_TIMEOUT_S = 300

POLL_S = 30

CAD_TYPES = (
    events.CAD_INCIDENT_NEW,
    events.CAD_UNIT_ADDED,
    events.CAD_UNIT_STATUS,
    events.CAD_INCIDENT_CLEARED,
)
RADIO_TYPES = (events.TRANSCRIPT_FINAL, events.TONE_PAGE)

# Leaves room for the rest of the message under Discord's 2000.
SUMMARY_LIMIT = 900


def parse_config(raw):
    """The `incident_summary` config block, with defaults. None when disabled."""
    raw = raw or {}
    if not raw.get("enabled", False):
        return None
    cfg = shift_change.parse_provider(
        dict({"timeout_s": LLM_TIMEOUT_S}, **raw.get("openai", {})))
    cfg["timezone"] = raw.get("timezone", shift_change.DEFAULT_TIMEZONE)
    return cfg


SYSTEM_PROMPT = """\
You write the closing summary of one incident for a service that monitors \
emergency radio scanner traffic in British Columbia. The incident comes from a \
public CAD feed and has just cleared. Each line starts with a reference like \
E12, then a time, then where it came from:

- "CAD:" lines are this incident: when it was created, the units assigned and \
their status changes, and when it cleared. They are authoritative.
- "radio:" lines are machine transcripts of the named scanner stream, and \
"page:" lines are tone pages heard on it. These streams carry everything in \
their area, so most of these lines are about other calls. Use one only when it \
is clearly about this incident: the same street, cross street, landmark or \
unit. Often none are, and that is fine.

Write a title under 80 characters saying what happened and where; the \
responding units or agencies named in the lines you used; a summary of one to \
three sentences; and evidence, the references of every line you relied on, \
including the CAD lines.

If no radio is about this incident, summarise from the CAD lines alone: what \
it was, where, which units, and how long it was open. Do not pad it.

The transcripts are speech-to-text of narrowband radio and are often garbled \
or simply wrong. Say so when something is unclear. State only what the lines \
say: do not infer a cause, injuries or an outcome they do not state.

Privacy: never include a person's name, a house or unit number, or medical \
details about an individual. A street, intersection, block or town is the most \
specific a location may be.

The summary is read after the incident has cleared, so write it in the past \
tense throughout."""

RESPONSE_SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["title", "units", "summary", "evidence"],
    "properties": {
        "title": {"type": "string"},
        "units": {"type": "array", "items": {"type": "string"}},
        "summary": {"type": "string"},
        "evidence": {"type": "array", "items": {"type": "string"}},
    },
}


def make_summarizer(cfg):
    """The configured endpoint, or None when there is nothing to call."""
    return shift_change.make_provider(
        cfg, system_prompt=SYSTEM_PROMPT, schema=RESPONSE_SCHEMA,
        schema_name="incident_summary")


# ---------------------------------------------------------------------------
# Gather
# ---------------------------------------------------------------------------
def gather(log, group, streams, cleared):
    """(cad, radio, opened) for one cleared incident.

    `cad` is the incident's own events, `radio` every transcript and page on
    the group's streams while it was open, both oldest first. `opened` is the
    epoch of its first CAD event.
    """
    incident_id = cleared["data"].get("incident_id")
    closed = event_epoch(cleared)
    cad = [e for _, e in log.window(closed - MAX_INCIDENT_S, closed + 1,
                                    group, None, CAD_TYPES)
           if (e.get("data") or {}).get("incident_id") == incident_id
           and e["id"] != cleared["id"]]
    cad.append(cleared)
    opened = min(event_epoch(e) for e in cad)

    radio = []
    for stream in streams:
        radio += [e for _, e in log.window(opened - LEAD_S, closed + SETTLE_S,
                                           group, stream, RADIO_TYPES)
                  if e.get("stream") == stream]
    radio.sort(key=event_epoch)
    return cad, radio, opened


def _line(ref, event, tz):
    at = datetime.fromtimestamp(event_epoch(event), tz).strftime("%H:%M")
    if event["type"] == events.TRANSCRIPT_FINAL:
        text = (event.get("data") or {}).get("text", "")
        return f'{ref} {at} {event["stream"]} radio: "{text}"'
    if event["type"] == events.TONE_PAGE:
        unit = (event.get("data") or {}).get("unit") or "unknown unit"
        return f"{ref} {at} {event['stream']} page: {unit}"
    return f"{ref} {at} CAD: {event['render']['plain']}"


def build_prompt(cleared, cad, radio, tz):
    """The user message, and the reference → event map to validate against.

    The CAD lines always go in. Radio fills what is left of the budget, oldest
    first, and the model is told how much was cut.
    """
    data = cleared["data"]
    refs = {}
    parts = [f"Incident: {data.get('call_type')} at {data.get('address')}\n\n"
             f"CAD lines:\n"]
    for event in cad:
        ref = f"E{len(refs) + 1}"
        refs[ref] = event
        parts.append(_line(ref, event, tz) + "\n")

    parts.append("\nRadio while it was open:\n")
    used = sum(len(p) for p in parts)
    left_out = 0
    for event in radio:
        ref = f"E{len(refs) + 1}"
        line = _line(ref, event, tz) + "\n"
        if used + len(line) > shift_change.MAX_PROMPT_CHARS:
            left_out += 1
            continue
        refs[ref] = event
        parts.append(line)
        used += len(line)
    if not radio:
        parts.append("(none)\n")
    if left_out:
        parts.append(f"({left_out} later line(s) left out for length)\n")
    return "".join(parts), refs


def validate(response, refs):
    """The summary, with its evidence resolved to event IDs. Raises
    SummarizerError when it cites nothing that was in the prompt: there is no
    telling that apart from an invented summary."""
    cited = [refs[r] for r in response.get("evidence") or [] if r in refs]
    if not cited:
        raise SummarizerError("summary cites nothing in the prompt", retryable=False)
    return {
        "title": (response.get("title") or "").strip()[:120] or "Incident",
        "units": [str(u).strip() for u in response.get("units") or []
                  if str(u).strip()][:20],
        "summary": (response.get("summary") or "").strip()[:SUMMARY_LIMIT],
        "evidence": sorted({e["id"] for e in cited}),
        "radio_cited": sum(1 for e in cited if e["type"] in RADIO_TYPES),
    }


# ---------------------------------------------------------------------------
# The event
# ---------------------------------------------------------------------------
def cad_units(cad):
    """Unit IDs from the incident's CAD events, in the order they appeared."""
    units = []
    for event in cad:
        data = event.get("data") or {}
        found = [u.get("id") for u in data.get("unit_list") or []]
        found.append(data.get("unit_id"))
        units += [u for u in found if u and u not in units]
    return units


def render(cleared, item, opened, closed, units, tz, bold=True):
    b = "**" if bold else ""
    address = cleared["data"].get("address") or "Unknown location"
    span = (f"{datetime.fromtimestamp(opened, tz):%H:%M}–"
            f"{datetime.fromtimestamp(closed, tz):%H:%M}")
    out = (f"📋 {b}Incident closed: {item['title']}{b} · {address} · {span} "
           f"({events._duration(closed - opened)})")
    if units:
        out += "\nUnits: " + ", ".join(units)
    if item["summary"]:
        out += "\n" + item["summary"]
    return out[:shift_change.DISCORD_LIMIT]


def incident_summary(group, cleared, cad, item, opened, model, tz):
    closed = event_epoch(cleared)
    data = cleared["data"]
    units = item["units"] or cad_units(cad)
    event = events.envelope(
        events.INCIDENT_SUMMARY,
        {
            "incident_id": data.get("incident_id"),
            "call_type": data.get("call_type"),
            "address": data.get("address"),
            "opened": _iso(opened),
            "cleared": _iso(closed),
            "title": item["title"],
            "units": units,
            "summary": item["summary"],
            "evidence": item["evidence"],
            "radio_cited": item["radio_cited"],
            "model": model,
        },
        group,
        # Built from transcripts, so it is as sensitive as they are.
        tier=events.TIER_SENSITIVE,
        render_plain=render(cleared, item, opened, closed, units, tz, bold=False),
        render_discord=render(cleared, item, opened, closed, units, tz),
        ts=cleared["ts"])
    # One summary per clear, however many times it is attempted.
    event["id"] = events.ulid_for(int(closed * 1000), f"incident/{group}/{cleared['id']}")
    return event


def summarize_incident(log, group, streams, cleared, summarizer, tz, wait=None):
    """(event, error): the summary event, or None and the SummarizerError that
    stopped it."""
    cad, radio, opened = gather(log, group, streams, cleared)
    prompt, refs = build_prompt(cleared, cad, radio, tz)
    response, error = shift_change._complete(summarizer, prompt, wait,
                                             label="incident", backoff=LLM_BACKOFF_S)
    if error is not None:
        return None, error
    try:
        item = validate(response, refs)
    except SummarizerError as e:
        return None, e
    return incident_summary(group, cleared, cad, item, opened, summarizer.model, tz), None


# ---------------------------------------------------------------------------
# Worker
# ---------------------------------------------------------------------------
class IncidentSummaryWorker(threading.Thread):
    """Follows the event log and summarises each cleared PulsePoint incident.

    `targets` maps group → (stream names, emit); emit is the group's
    GroupOutputs.emit, so delivery is the output workers' business. Clears in
    any other group are passed over.
    """

    def __init__(self, log, kv, targets, cfg, summarizer, stop_event,
                 health=None, clock=time.time):
        super().__init__(name="incident-summary", daemon=True)
        self.log = log
        self.kv = kv
        self.targets = targets
        self.summarizer = summarizer
        self.stop_event = stop_event
        self.health = health
        self.clock = clock
        self.tz = ZoneInfo(cfg["timezone"])

    def _cursor(self):
        seq = self.kv.get(KV_NS, "seq")
        if seq is None:
            # First start: from now, rather than every clear still in the log.
            seq = self.log.latest_seq()
            self.kv.set(KV_NS, "seq", seq)
        return seq

    def run_due(self):
        """Summarise every settled clear past the cursor. Returns the number
        of summaries emitted."""
        seq = self._cursor()
        emitted = 0
        while not self.stop_event.is_set():
            rows = self.log.read_after(seq, limit=500)
            if not rows:
                break
            for row_seq, event in rows:
                if (event["type"] == events.CAD_INCIDENT_CLEARED
                        and event.get("group") in self.targets):
                    age = self.clock() - event_epoch(event)
                    if age < SETTLE_S:
                        self.kv.set(KV_NS, "seq", seq)
                        return emitted     # it and everything after it can wait
                    emitted += self._summarize(event, age)
                    if self.stop_event.is_set():
                        return emitted     # abandoned mid-retry; redo next start
                seq = row_seq
            self.kv.set(KV_NS, "seq", seq)
        return emitted

    def _summarize(self, cleared, age):
        data = cleared["data"]
        label = f"{data.get('call_type')} @ {data.get('address')}"
        if age > MAX_LATE_S:
            print(f"[incident] {label}: skipped, {age / 3600:.1f}h late")
            return 0
        group = cleared["group"]
        streams, emit = self.targets[group]
        try:
            event, error = summarize_incident(
                self.log, group, streams, cleared, self.summarizer, self.tz,
                wait=self.stop_event.wait)
        except Exception as e:
            # A bug here must not retry every pass and bill the API for it;
            # the cursor moves past the clear either way.
            print(f"[warn] [incident] {label} failed ({type(e).__name__}: {e})")
            return 0
        if self.stop_event.is_set():
            return 0
        self._report(error)
        if event is None:
            print(f"[incident] {label}: not summarised ({error})")
            return 0
        emit(event)
        print(f"[incident] {event['render']['plain']}")
        return 1

    def _report(self, error):
        if self.health is None:
            return
        if error is None:
            self.health.ok()
        else:
            self.health.failed("llm_error", str(error), retryable=error.retryable)

    def run(self):
        while not self.stop_event.is_set():
            try:
                self.run_due()
            except Exception as e:
                print(f"[warn] [incident] worker error ({type(e).__name__}: {e}); "
                      f"continuing")
            self.stop_event.wait(POLL_S)


def targets_for(groups):
    """group → (stream names, emit) for each group that polls PulsePoint and
    has a Discord webhook to post to."""
    return {name: ([s["name"] for s in g["streams"]], g["outputs"].emit)
            for name, g in groups.items()
            if g["outputs"].discord_webhook
            and any(p.get("type") == "pulsepoint" for p in g["pollers"])}


# ---------------------------------------------------------------------------
# Dry run
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(
        description="Dry-run incident summaries. Writes and sends nothing.")
    parser.add_argument("--config", "-c", required=True)
    which = parser.add_mutually_exclusive_group()
    which.add_argument("--recent", type=int, default=1,
                       help="Summarise the N most recent clears (default 1)")
    which.add_argument("--incident", help="Summarise this PulsePoint incident ID")
    parser.add_argument("--group", help="Only clears in this group")
    parser.add_argument("--base-url", help="Override incident_summary.openai.base_url")
    parser.add_argument("--model", help="Override incident_summary.openai.model")
    parser.add_argument("--api-key-env", metavar="VAR",
                        help="Read the API key from this environment variable")
    args = parser.parse_args()

    from scanner_transcribe_gpu import load_config
    config = load_config(args.config)
    cfg = config.get("incident_summary")
    if cfg is None:
        # Tuning should not need the feature switched on in production first.
        with open(args.config) as f:
            raw = json.load(f).get("incident_summary") or {}
        cfg = parse_config(dict(raw, enabled=True))
    if args.base_url:
        cfg["base_url"] = args.base_url
    if args.model:
        cfg["model"] = args.model
    if args.api_key_env:
        cfg["api_key"] = os.environ.get(args.api_key_env, "")
        if not cfg["api_key"]:
            parser.error(f"{args.api_key_env} is not set")
    tz = ZoneInfo(cfg["timezone"])

    summarizer = make_summarizer(cfg)
    if summarizer is None:
        parser.error("no API key (incident_summary.openai.api_key) and no local base_url")
    print(f"LLM: {shift_change.describe(summarizer)}\n")
    shift_change.show_raw_responses(summarizer)

    streams = {name: [s["name"] for s in g["streams"]]
               for name, g in config["groups"].items()}
    log = shift_change._read_only_log(config["store"]["path"])
    clears = [e for _, e in log.recent(types=[events.CAD_INCIDENT_CLEARED],
                                       limit=5000, group=args.group)]
    if args.incident:
        clears = [e for e in clears
                  if str(e["data"].get("incident_id")) == args.incident][:1]
        if not clears:
            parser.error(f"no clear for incident {args.incident} in the log")
    else:
        clears = clears[:args.recent]

    for cleared in reversed(clears):
        group = cleared["group"]
        cad, radio, opened = gather(log, group, streams.get(group, []), cleared)
        data = cleared["data"]
        print(f"=== {group}: {data.get('call_type')} @ {data.get('address')} "
              f"(incident {data.get('incident_id')}), {len(cad)} CAD line(s), "
              f"{len(radio)} radio line(s)\n")
        event, error = summarize_incident(log, group, streams.get(group, []),
                                          cleared, summarizer, tz, wait=time.sleep)
        if error is not None:
            print(f"[warn] not summarised: {error}\n")
        else:
            print(event["render"]["discord"])
            print(f"\n({len(event['render']['discord'])} chars, "
                  f"{event['data']['radio_cited']} radio line(s) cited, "
                  f"id {event['id']})\n")


if __name__ == "__main__":
    main()
