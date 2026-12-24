#!/usr/bin/env python3
"""
shift_change.py — a summary of each stream's major events at shift change.

At each configured boundary (07:00 and 19:00 local by default) every stream in
a group with a Discord webhook gets a look back over the shift that just ended.
If anything major happened on it, one `shift.summary` event is appended to the
log and the group's Discord worker delivers it like anything else. If nothing
did, nothing is posted.

Two stages, so the model only sees what is worth its attention:

  1. Score, no LLM. The shift's events are cut into clusters wherever the
     radio goes quiet for a while, and each cluster is scored from things that
     are cheap to count and easy to argue with: multi-unit CAD incidents, a
     declared wildfire, several departments paged together, dispatch phrases
     like "working fire", and plain volume. A quiet shift stops here.
  2. Summarise. The clusters that clear `min_score` go to an OpenAI-compatible
     chat completions endpoint, which returns structured items. Every item
     must cite the events it rests on by reference, and a reference to
     anything that was not in the prompt is dropped — transcripts are machine
     guesses, and a summary of a hallucination is a more convincing
     hallucination. Times come from the cited events, never from the model.

If the endpoint fails, a `fallback` endpoint is tried when one is configured
(a hosted provider first, the local model behind it). If that is down too past
a bounded retry, or no key is configured, the summary is built from the scores
alone and marked `fallback`. A shift change
should never silently not happen.

Re-running a shift cannot post twice: the event's ID is derived from the
stream and the shift, and the log is idempotent on ID.

Dry run against the live database, which writes and sends nothing:

    python shift_change.py --config config.json --stream "Mid Island"
    python shift_change.py -c config.json -s "Mid Island" --end "2026-10-26 07:00" --no-llm

See docs/architecture.md.

Requirements:
    None (stdlib only)
"""

import argparse
import json
import os
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import events

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
DEFAULT_TIMES = ("07:00", "19:00")
DEFAULT_TIMEZONE = "America/Vancouver"
DEFAULT_MIN_SCORE = 6
DEFAULT_MODEL = "gpt-5-mini"
DEFAULT_BASE_URL = "https://api.openai.com/v1"

# Radio quiet for this long ends a cluster. Long enough that one incident's
# dispatch, on-scene and clear stay together; short enough that a busy evening
# is not one blob.
CLUSTER_GAP_S = 15 * 60

# Scoring weights. A dispatch phrase is enough to make a cluster a candidate on
# its own: the model is the second filter, so a false positive costs one cheap
# call, while a miss loses the shift's biggest event. Volume is weak evidence —
# a busy evening of routine traffic is still routine.
KEYWORD_WEIGHT = 6
TRANSMISSIONS_PER_POINT = 20

# Wait this long past a boundary before summarising, so a transmission still
# being transcribed at 06:59:58 makes it into the shift it belongs to.
SETTLE_S = 90

# A boundary missed by more than this (the scanner was down) is skipped rather
# than posted late. A 07:00 summary at 07:20 is useful; at 15:00 it is noise.
MAX_LATE_S = 4 * 3600

# Retry backoff for a retryable LLM failure, seconds. When it runs out the
# summary falls back to the scores; the total is bounded so a long outage
# delays the post by minutes, not hours.
LLM_BACKOFF_S = (30, 60, 120, 300)
# Per attempt. Generous because a local model that thinks before answering can
# spend minutes on a busy shift; override with `openai.timeout_s`.
LLM_TIMEOUT_S = 300
# Cap on the answer, so a model stuck repeating itself fails fast and the
# fallback gets the rest of the time. Real answers run 200–450 tokens. On
# 2026-12-23 qwen2.5:14b on the LAN box wrote ~2,400 tokens of a Comox Valley
# shift without finishing and used the whole 600s timeout. Not applied to
# OpenAI itself by default: its reasoning models reject `max_tokens` and count
# hidden reasoning against it. Override or disable (null) with
# `openai.max_tokens`.
MAX_TOKENS = 1500

# OpenAI errors that arrive as a 429 but will not clear by waiting, matched
# against both the error's `type` and its `code`. The type is the stable one:
# an exhausted prepaid balance is type insufficient_quota with code
# credit_balance_exhausted, and the codes have changed before.
PERMANENT_ERRORS = frozenset({"insufficient_quota", "credit_balance_exhausted",
                              "billing_hard_limit_reached"})

# What the model sees, at most. Clusters past this are summarised from their
# scores alone, so an extraordinary shift degrades rather than fails.
MAX_PROMPT_CHARS = 60000

# Discord rejects a message over 2000 characters, permanently.
DISCORD_LIMIT = 2000

# Phrases that mean something out of the ordinary on dispatch radio. Matched
# case-insensitively as whole words, against transcripts and CAD call types —
# whole words so that "mci" is not found in "McIntyre". Override with
# `shift_change.keywords`; tune with the dry run.
DEFAULT_KEYWORDS = (
    "structure fire", "working fire", "fully involved", "second alarm",
    "2nd alarm", "third alarm", "mayday", "evacuate", "evacuation",
    "evacuating", "entrapment", "entrapped",
    "extrication", "rollover", "head-on", "head on", "cardiac arrest",
    "multiple patients", "mass casualty", "mci", "water rescue", "missing person",
    "search and rescue", "hazmat", "gas leak", "explosion", "shots fired",
    "stabbing", "interface fire", "wildfire", "aircraft", "mutual aid",
    "lines down", "highway closed", "road closed", "fatal",
)

# What a shift is built from. Unit status changes are left out: they are the
# bulk of CAD traffic and say little the incident and its units do not.
SOURCE_TYPES = (
    events.TRANSCRIPT_FINAL,
    events.TONE_PAGE,
    events.CAD_INCIDENT_NEW,
    events.CAD_INCIDENT_CLEARED,
    events.CAD_UNIT_ADDED,
    events.CAD_NFR_INCIDENT,
    events.WILDFIRE_DECLARED,
    events.WILDFIRE_UPDATE,
)

# Events that are this stream's own. CAD and wildfire events belong to the
# whole group, so a cluster needs at least one of these to be a candidate —
# otherwise a group's every big CAD call would be reported once per stream.
STREAM_OWN_TYPES = (events.TRANSCRIPT_FINAL, events.TONE_PAGE)

KV_NS = "shift_change"


def parse_config(raw):
    """The `shift_change` config block, with defaults. None when disabled."""
    raw = raw or {}
    if not raw.get("enabled", False):
        return None
    times = []
    for value in raw.get("times", DEFAULT_TIMES):
        hour, minute = (int(part) for part in value.split(":"))
        times.append((hour, minute))
    cfg = {
        "times": sorted(times),
        "timezone": raw.get("timezone", DEFAULT_TIMEZONE),
        "min_score": raw.get("min_score", DEFAULT_MIN_SCORE),
        "keywords": tuple(k.lower() for k in raw.get("keywords", DEFAULT_KEYWORDS)),
        # Tried when the `openai` endpoint fails, so a hosted provider being
        # down falls back to a local model before it falls back to the scores.
        "fallback": parse_provider(raw["fallback"]) if raw.get("fallback") else None,
    }
    cfg.update(parse_provider(raw.get("openai", {})))
    return cfg


def parse_provider(raw):
    """One OpenAI-compatible endpoint's settings, with defaults."""
    base_url = raw.get("base_url", DEFAULT_BASE_URL)
    is_openai = base_url.rstrip("/") == DEFAULT_BASE_URL
    return {
        "api_key": raw.get("api_key") or "",
        "model": raw.get("model", DEFAULT_MODEL),
        "base_url": base_url,
        "timeout_s": raw.get("timeout_s", LLM_TIMEOUT_S),
        "max_tokens": raw.get("max_tokens", None if is_openai else MAX_TOKENS),
    }


# ---------------------------------------------------------------------------
# Shift boundaries
#
# Built from local wall-clock times, so the two nights a year the clocks change
# are an 11 or 13 hour shift rather than a summary at 06:00 or 08:00.
# ---------------------------------------------------------------------------
def _boundaries_near(epoch, times, tz):
    day = datetime.fromtimestamp(epoch, tz).date()
    out = []
    for delta in (-2, -1, 0, 1, 2):
        d = day + timedelta(days=delta)
        for hour, minute in times:
            out.append(datetime(d.year, d.month, d.day, hour, minute,
                                tzinfo=tz).timestamp())
    return sorted(out)


def latest_boundary(epoch, times, tz):
    """The most recent boundary at or before `epoch`."""
    return max(b for b in _boundaries_near(epoch, times, tz) if b <= epoch)


def previous_boundary(boundary, times, tz):
    """The boundary before `boundary`, i.e. the start of the shift it ends."""
    return max(b for b in _boundaries_near(boundary, times, tz) if b < boundary)


def next_boundary(epoch, times, tz):
    return min(b for b in _boundaries_near(epoch, times, tz) if b > epoch)


# ---------------------------------------------------------------------------
# Stage 1: cluster and score
# ---------------------------------------------------------------------------
def event_epoch(event):
    return datetime.fromisoformat(event["ts"].replace("Z", "+00:00")).timestamp()


def cluster(shift_events, gap_s=CLUSTER_GAP_S):
    """Split time-ordered events wherever nothing happens for `gap_s`."""
    clusters = []
    last = None
    for event in shift_events:
        at = event_epoch(event)
        if last is None or at - last > gap_s:
            clusters.append([])
        clusters[-1].append(event)
        last = at
    return clusters


def _unit_count(data):
    units = data.get("unit_list")
    if isinstance(units, list):
        return len(units)
    apparatuses = data.get("apparatuses") or ""
    return len([a for a in re.split(r"[,;]", apparatuses) if a.strip()])


def _keyword_pattern(keywords):
    return re.compile(r"\b(" + "|".join(re.escape(k) for k in keywords) + r")\b",
                      re.IGNORECASE)


def keyword_hits(events_in_cluster, keywords):
    """The distinct keywords found in a cluster's transcripts and call types."""
    pattern = _keyword_pattern(keywords)
    hits = set()
    for event in events_in_cluster:
        data = event.get("data") or {}
        text = data.get("text") if event["type"] == events.TRANSCRIPT_FINAL \
            else data.get("call_type")
        hits.update(m.lower() for m in pattern.findall(text or ""))
    return hits


def score(events_in_cluster, keywords):
    """(score, reasons). Reasons are what the dry run prints, so a threshold
    that is wrong can be argued with rather than guessed at."""
    total = 0
    reasons = []
    transcripts = 0
    paged = set()
    pages = 0
    incidents = 0
    for event in events_in_cluster:
        etype, data = event["type"], event.get("data") or {}
        if etype == events.TRANSCRIPT_FINAL:
            transcripts += 1
        elif etype == events.TONE_PAGE:
            pages += 1
            paged.add(data.get("unit") or data.get("tone_key"))
        elif etype in (events.CAD_INCIDENT_NEW, events.CAD_NFR_INCIDENT):
            incidents += 1
            units = _unit_count(data)
            if units >= 3:
                total += 3
                reasons.append(f"CAD {data.get('call_type')} with {units} units")
        elif etype == events.WILDFIRE_DECLARED:
            total += 6
            reasons.append("wildfire declared")
        elif etype == events.WILDFIRE_UPDATE:
            total += 1

    hits = keyword_hits(events_in_cluster, keywords)
    if hits:
        total += KEYWORD_WEIGHT * len(hits)
        reasons.append("keywords: " + ", ".join(sorted(hits)))
    if incidents:
        total += incidents
        reasons.append(f"{incidents} CAD incident(s)")
    if pages:
        total += pages
        if len(paged) >= 2:
            total += 3
        reasons.append(f"{pages} page(s) to {len(paged)} unit(s)")
    if transcripts >= TRANSMISSIONS_PER_POINT:
        total += transcripts // TRANSMISSIONS_PER_POINT
        reasons.append(f"{transcripts} transmissions")
    return total, reasons


def candidates(shift_events, keywords, min_score):
    """Clusters worth summarising, as (score, reasons, events) tuples."""
    out = []
    for c in cluster(shift_events):
        if not any(e["type"] in STREAM_OWN_TYPES for e in c):
            continue
        s, reasons = score(c, keywords)
        if s >= min_score:
            out.append((s, reasons, c))
    return out


# ---------------------------------------------------------------------------
# Stage 2: summarise
# ---------------------------------------------------------------------------
class SummarizerError(Exception):
    def __init__(self, message, retryable=True):
        super().__init__(message)
        self.retryable = retryable


SYSTEM_PROMPT = """\
You write the shift-change briefing for a service that monitors emergency radio \
scanner traffic in British Columbia. You are given clusters of activity from one \
scanner stream over one shift. Each line starts with a reference like E12, then \
a time, then where it came from:

- "radio:" lines are machine transcripts of this stream's radio traffic.
- "page:" lines are tone pages heard on this stream.
- "region feed:" lines are CAD incidents and wildfires from public agency feeds \
covering a whole region. Most of them are in communities this stream does not \
cover, and they appear here only because they happened at the same time as \
this stream's traffic. Use one only when this stream's radio or pages are \
clearly about the same incident; otherwise ignore it entirely.

Report only incidents that a responder coming on shift would want to know \
about: working or structure fires, collisions with serious injuries, \
entrapment or several vehicles, multi-agency or mutual-aid responses, rescues, \
evacuations, wildfires that are growing or out of control, hazardous \
materials, anything prolonged or unusual. Leave out routine medical calls, \
single-unit alarms, minor collisions (no injuries or entrapment reported, \
vehicles towed), small fires already under control or out, and ordinary \
traffic. A busy shift is not an incident. Several clusters may be the same \
incident; report it once. When in doubt, leave it out. If nothing qualifies, \
return no items.

The transcripts are speech-to-text of narrowband radio and are often garbled \
or simply wrong. Prefer region-feed lines where they agree, and say so when \
something is unclear. State only what the lines say: do not infer a cause, an \
incident type or an outcome they do not state.

Privacy: never include a person's name, a house or unit number, or medical \
details about an individual. A street, block, neighbourhood or town is the \
most specific a location may be.

The briefing is read after the shift has ended, so write it in the past tense \
throughout: "crews responded", "a patient was trapped", never "are responding" \
or "is trapped". You do not know what is happening now.

For each item: a title under 80 characters; the location (empty if unknown); \
the responding units or agencies named in the lines; a summary of one to three \
sentences; and evidence, the references of every line you relied on."""

RESPONSE_SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["items"],
    "properties": {
        "items": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["title", "location", "units", "summary", "evidence"],
                "properties": {
                    "title": {"type": "string"},
                    "location": {"type": "string"},
                    "units": {"type": "array", "items": {"type": "string"}},
                    "summary": {"type": "string"},
                    "evidence": {"type": "array", "items": {"type": "string"}},
                },
            },
        },
    },
}


def _line(ref, event, tz):
    at = datetime.fromtimestamp(event_epoch(event), tz).strftime("%H:%M")
    if event["type"] == events.TRANSCRIPT_FINAL:
        text = (event.get("data") or {}).get("text", "")
        return f'{ref} {at} radio: "{text}"'
    # Labelled by scope, because a group's CAD and wildfire events are mostly
    # somewhere this stream does not cover, and the model cannot tell that
    # from the line itself.
    source = "page" if event.get("stream") else "region feed"
    return f"{ref} {at} {source}: {event['render']['plain']}"


def build_prompt(stream, start, end, clusters, tz):
    """The user message, and the reference → event map to validate against.

    Short references rather than ULIDs: they are cheaper, and a model copying
    a 26-character ID is a model with 26 chances to get it wrong.
    """
    fmt = "%a %b %d %H:%M"
    head = (f"Stream: {stream}\nShift: {datetime.fromtimestamp(start, tz):{fmt}} "
            f"to {datetime.fromtimestamp(end, tz):{fmt}} ({tz.key})\n")
    parts = [head]
    refs = {}
    used = len(head)
    included = 0
    for index, (s, reasons, c) in enumerate(clusters, 1):
        lines = [f"\nCluster {index} (score {s}: {'; '.join(reasons) or 'activity'})"]
        cluster_refs = {}
        for event in c:
            ref = f"E{len(refs) + len(cluster_refs) + 1}"
            cluster_refs[ref] = event
            lines.append(_line(ref, event, tz))
        block = "\n".join(lines) + "\n"
        if used + len(block) > MAX_PROMPT_CHARS and included:
            break
        parts.append(block)
        refs.update(cluster_refs)
        used += len(block)
        included += 1
    return "".join(parts), refs, included


class OpenAISummarizer:
    """Chat completions with a strict JSON schema. Any OpenAI-compatible
    endpoint works, which is the door left open for a local model later."""

    def __init__(self, api_key, model=DEFAULT_MODEL, base_url=DEFAULT_BASE_URL,
                 timeout=LLM_TIMEOUT_S, system_prompt=None, schema=None,
                 schema_name="shift_summary", max_tokens=None):
        self.api_key = api_key
        self.max_tokens = max_tokens
        self.model = model
        self.base_url = base_url
        self.url = base_url.rstrip("/") + "/chat/completions"
        self.timeout = timeout
        self.system_prompt = system_prompt or SYSTEM_PROMPT
        self.schema = schema or RESPONSE_SCHEMA
        self.schema_name = schema_name

    def system_message(self):
        """The system prompt, with the response format spelled out in words.

        response_format alone is not enough. From late November 2026,
        logfare/auto sent requests to models that ignore it and answer in
        markdown. That failed every incident summary and pushed every shift
        summary onto the local fallback. A model told in the prompt itself
        answers in JSON either way.
        """
        return (f"{self.system_prompt}\n\nRespond with only a JSON object, with "
                f"no markdown and no other text, matching this JSON Schema:\n"
                f"{json.dumps(self.schema)}")

    def complete(self, prompt):
        """The parsed response object. Raises SummarizerError."""
        payload = {
            "model": self.model,
            "messages": [
                {"role": "system", "content": self.system_message()},
                {"role": "user", "content": prompt},
            ],
            "response_format": {
                "type": "json_schema",
                "json_schema": {"name": self.schema_name, "strict": True,
                                "schema": self.schema},
            },
        }
        if self.max_tokens:
            payload["max_tokens"] = self.max_tokens
        headers = {"Content-Type": "application/json",
                   "User-Agent": "ScannerFeed/1.0"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        req = urllib.request.Request(
            self.url, data=json.dumps(payload).encode("utf-8"), headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                body = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            # 429 and 5xx pass; a bad key, a bad model name or a rejected
            # request will read the same after any amount of waiting. So will
            # an account out of credit, which OpenAI also answers with 429 —
            # retrying that only delays the fallback by the whole backoff.
            detail, kinds, raw = "", set(), ""
            try:
                raw = e.read().decode("utf-8", "replace")
                error = json.loads(raw)["error"]
                detail = error.get("message") or ""
                kinds = {error.get("type"), error.get("code")}
            except Exception:
                pass
            if not detail:
                # Not OpenAI's error shape (a proxy's page, or a provider
                # with its own), so show what came back rather than nothing.
                detail = " ".join(raw.split())[:300]
            retry_after = e.headers.get("Retry-After") if e.headers else None
            if retry_after:
                detail += f" (Retry-After: {retry_after})"
            retryable = (e.code == 429 and not kinds & PERMANENT_ERRORS) \
                or e.code >= 500
            raise SummarizerError(f"HTTP {e.code} {e.reason} {detail}".strip(),
                                  retryable=retryable)
        except urllib.error.URLError as e:
            raise SummarizerError(f"{type(e.reason).__name__}: {e.reason}")
        except (TimeoutError, OSError) as e:
            raise SummarizerError(f"{type(e).__name__}: {e}")
        except ValueError as e:
            raise SummarizerError(f"unparseable response: {e}")

        try:
            choice = body["choices"][0]
            message = choice["message"]
        except (KeyError, IndexError, TypeError):
            raise SummarizerError("response has no choices")
        if message.get("refusal"):
            raise SummarizerError(f"refused: {message['refusal']}", retryable=False)
        if choice.get("finish_reason") == "length":
            limit = f" at max_tokens {self.max_tokens}" if self.max_tokens else ""
            raise SummarizerError(f"response truncated{limit}", retryable=False)
        content = (message.get("content") or "").strip()
        # Some models wrap the object in a ```json fence even when told not to.
        if content.startswith("```"):
            content = content.split("\n", 1)[-1].rsplit("```", 1)[0]
        try:
            return json.loads(content)
        except ValueError:
            raise SummarizerError("response is not JSON", retryable=False)


class FallbackSummarizer:
    """The primary endpoint, then the fallback when it fails in any way.

    Any failure at all moves on, not only the retryable ones: a hosted
    provider that rejects the key or answers in the wrong shape is exactly
    when the local model should take over. `model` is whichever answered last,
    so the summary records who actually wrote it.
    """

    def __init__(self, primary, fallback):
        self.primary = primary
        self.fallback = fallback
        self.model = primary.model

    def complete(self, prompt):
        try:
            response = self.primary.complete(prompt)
            self.model = self.primary.model
            return response
        except SummarizerError as e:
            print(f"[shift] {self.primary.model} failed ({e}); "
                  f"trying {self.fallback.model}")
            first = e
        try:
            response = self.fallback.complete(prompt)
        except SummarizerError as e:
            raise SummarizerError(f"{first}; fallback {self.fallback.model}: {e}",
                                  retryable=e.retryable)
        self.model = self.fallback.model
        return response


def make_provider(cfg, **kwargs):
    """An OpenAISummarizer for one parse_provider() block, or None when there
    is nothing to call.

    A key is needed only for OpenAI itself. A local server such as Ollama
    takes none, so any `base_url` other than OpenAI's counts as configured.
    """
    if not cfg["api_key"] and cfg["base_url"].rstrip("/") == DEFAULT_BASE_URL:
        return None
    return OpenAISummarizer(cfg["api_key"], cfg["model"], cfg["base_url"],
                            timeout=cfg["timeout_s"],
                            max_tokens=cfg.get("max_tokens"), **kwargs)


def make_summarizer(cfg):
    """The configured summarizer, with its fallback if one is configured, or
    None when there is nothing to call."""
    primary = make_provider(cfg)
    fallback = make_provider(cfg["fallback"]) if cfg.get("fallback") else None
    if primary is None or fallback is None:
        return primary or fallback
    return FallbackSummarizer(primary, fallback)


def describe(summarizer):
    """For the startup line and the dry run."""
    if isinstance(summarizer, FallbackSummarizer):
        return f"{describe(summarizer.primary)}, falling back to {describe(summarizer.fallback)}"
    return f"{summarizer.model} at {summarizer.base_url} (timeout {summarizer.timeout}s)"


def _iso(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat(
        timespec="seconds").replace("+00:00", "Z")


def validate(response, refs):
    """Items whose evidence is real, with times taken from that evidence.

    An item citing nothing that was in the prompt is dropped whole: there is no
    way to tell it apart from an invented one.
    """
    items = []
    for raw in response.get("items") or []:
        cited = [refs[r] for r in raw.get("evidence") or [] if r in refs]
        if not cited:
            continue
        times = [event_epoch(e) for e in cited]
        items.append({
            "title": (raw.get("title") or "").strip()[:120] or "Untitled",
            "location": (raw.get("location") or "").strip()[:120],
            "units": [str(u).strip() for u in raw.get("units") or [] if str(u).strip()][:20],
            "summary": (raw.get("summary") or "").strip()[:600],
            "start": _iso(min(times)),
            "end": _iso(max(times)),
            "evidence": sorted({e["id"] for e in cited}),
        })
    items.sort(key=lambda item: item["start"])
    return items


def fallback_items(clusters, keywords):
    """One item per candidate cluster, from the scores alone.

    Titled from what the radio said before what CAD said: CAD events belong to
    the whole group, so the first one in a cluster may be another stream's.
    """
    items = []
    for s, reasons, c in clusters:
        hits = keyword_hits(c, keywords)
        cad = [e for e in c if e["type"] in (events.CAD_INCIDENT_NEW,
                                              events.CAD_NFR_INCIDENT)]
        fires = [e for e in c if e["type"] == events.WILDFIRE_DECLARED]
        paged = sorted({(e.get("data") or {}).get("unit") for e in c
                        if e["type"] == events.TONE_PAGE} - {None})
        if hits:
            title = "Radio: " + ", ".join(sorted(hits))
            location = ""
        elif cad:
            data = cad[0].get("data") or {}
            title = data.get("call_type") or "CAD incident"
            location = data.get("address") or data.get("location") or ""
        elif fires:
            title = fires[0]["render"]["plain"]
            location = ""
        else:
            title = f"Radio activity ({len(c)} events)"
            location = ""
        times = [event_epoch(e) for e in c]
        items.append({
            "title": title[:120],
            "location": location[:120],
            "units": paged[:20],
            "summary": "; ".join(reasons) + f" (score {s})",
            "start": _iso(min(times)),
            "end": _iso(max(times)),
            "evidence": [e["id"] for e in c][:50],
        })
    return items


# ---------------------------------------------------------------------------
# The event
# ---------------------------------------------------------------------------
def _span(item, tz):
    start = datetime.fromisoformat(item["start"].replace("Z", "+00:00")).astimezone(tz)
    end = datetime.fromisoformat(item["end"].replace("Z", "+00:00")).astimezone(tz)
    if end - start < timedelta(minutes=1):
        return start.strftime("%H:%M")
    return f"{start:%H:%M}–{end:%H:%M}"


def render(stream, start, end, items, tz, fallback_reason=None, bold=True):
    """The message, kept under Discord's limit by dropping trailing items."""
    b = "**" if bold else ""
    s = datetime.fromtimestamp(start, tz)
    e = datetime.fromtimestamp(end, tz)
    head = f"🔄 {b}Shift change: {stream}{b} · {s:%a %H:%M}–{e:%a %H:%M}"
    if fallback_reason:
        head += f"\n(automatic summary, LLM unavailable: {fallback_reason})"
    blocks = []
    for item in items:
        line = f"{b}{item['title']}{b}"
        if item["location"]:
            line += f" · {item['location']}"
        line += f" · {_span(item, tz)}"
        if item["units"]:
            line += "\nUnits: " + ", ".join(item["units"])
        if item["summary"]:
            line += "\n" + item["summary"]
        blocks.append(line)

    out = head
    for index, block in enumerate(blocks):
        remaining = len(blocks) - index
        more = f"\n\n…and {remaining} more"
        if len(out) + 2 + len(block) + len(more) > DISCORD_LIMIT - 50:
            return out + more
        out += "\n\n" + block
    return out


def shift_summary(group, stream, start, end, items, tz, model=None,
                  fallback_reason=None, candidate_count=0):
    data = {
        "shift_start": _iso(start),
        "shift_end": _iso(end),
        "timezone": tz.key,
        "items": items,
        "candidates": candidate_count,
        "model": model,
        "fallback": fallback_reason is not None,
        "fallback_reason": fallback_reason,
    }
    event = events.envelope(
        events.SHIFT_SUMMARY, data, group, stream=stream,
        # Built from transcripts, so it is as sensitive as they are.
        tier=events.TIER_SENSITIVE,
        render_plain=render(stream, start, end, items, tz, fallback_reason, bold=False),
        render_discord=render(stream, start, end, items, tz, fallback_reason),
        ts=_iso(end))
    event["id"] = events.ulid_for(int(end * 1000), f"{group}/{stream}/{start}")
    return event


def _complete(summarizer, prompt, wait, label="shift", backoff=None):
    """(response, None) or (None, the last SummarizerError), retrying the
    retryable ones on LLM_BACKOFF_S."""
    backoff = LLM_BACKOFF_S if backoff is None else backoff
    for attempt in range(len(backoff) + 1):
        try:
            return summarizer.complete(prompt), None
        except SummarizerError as e:
            if not e.retryable or attempt == len(backoff):
                return None, e
            # Said out loud: a retry is minutes of waiting that otherwise
            # looks exactly like a hang.
            print(f"[{label}] LLM attempt {attempt + 1} failed ({e}); "
                  f"retrying in {backoff[attempt]}s")
            if wait is not None and wait(backoff[attempt]):
                return None, e


def summarize_shift(log, group, stream, start, end, cfg, summarizer=None,
                    wait=None, llm_down=False):
    """Build the shift's summary event. Returns (event, llm_error); the event
    is None when nothing major happened.

    `wait(seconds)` sleeps between retries and returns True to abandon them,
    for shutdown. `llm_down` skips straight to the fallback, for when the
    stream before this one just found the endpoint down.
    """
    tz = ZoneInfo(cfg["timezone"])
    shift_events = [e for _, e in log.window(start, end, group, stream, SOURCE_TYPES)]
    found = candidates(shift_events, cfg["keywords"], cfg["min_score"])
    if not found:
        return None, None

    if summarizer is None:
        reason, error = "no API key configured", None
    elif llm_down:
        reason, error = "endpoint unavailable", None
    else:
        prompt, refs, included = build_prompt(stream, start, end, found, tz)
        response, error = _complete(summarizer, prompt, wait)
        if error is None:
            items = validate(response, refs)
            if not items:
                # The model saw the candidates and judged none of them major.
                return None, None
            # Clusters past the prompt budget are still reported.
            items += fallback_items(found[included:], cfg["keywords"])
            return shift_summary(group, stream, start, end, items, tz,
                                 model=summarizer.model,
                                 candidate_count=len(found)), None
        reason = str(error)[:200]

    return shift_summary(group, stream, start, end, fallback_items(found, cfg["keywords"]), tz,
                         fallback_reason=reason,
                         candidate_count=len(found)), error


# ---------------------------------------------------------------------------
# Scheduler
# ---------------------------------------------------------------------------
class ShiftScheduler(threading.Thread):
    """Runs each stream's summary once per boundary, durably.

    The last boundary done is kept per stream in the kv table, so a restart
    neither repeats a shift nor forgets one it slept through — up to
    MAX_LATE_S, past which a late summary is skipped instead.

    `targets` is (group, stream, emit) per stream; emit is the group's
    GroupOutputs.emit, so delivery is the output workers' business.
    """

    def __init__(self, log, kv, targets, cfg, summarizer, stop_event,
                 health=None, clock=time.time):
        super().__init__(name="shift-change", daemon=True)
        self.log = log
        self.kv = kv
        self.targets = targets
        self.cfg = cfg
        self.summarizer = summarizer
        self.stop_event = stop_event
        self.health = health
        self.clock = clock
        self.tz = ZoneInfo(cfg["timezone"])

    def run_due(self):
        """Summarise every stream whose latest boundary has not been done.
        Returns the number of summaries emitted."""
        now = self.clock()
        end = latest_boundary(now - SETTLE_S, self.cfg["times"], self.tz)
        start = previous_boundary(end, self.cfg["times"], self.tz)
        llm_down = False
        emitted = 0
        for group, stream, emit in self.targets:
            if self.stop_event.is_set():
                break
            key = f"{group}/{stream}"
            done = self.kv.get(KV_NS, key)
            if done is not None and done >= end:
                continue
            label = f"{stream} {datetime.fromtimestamp(end, self.tz):%a %H:%M}"
            if now - end > MAX_LATE_S:
                print(f"[shift] {label}: skipped, {(now - end) / 3600:.1f}h late")
            else:
                try:
                    event, error = summarize_shift(
                        self.log, group, stream, start, end, self.cfg,
                        self.summarizer, wait=self.stop_event.wait,
                        llm_down=llm_down)
                    if self.stop_event.is_set():
                        break   # retries abandoned for shutdown; rerun next start
                    self._report(error)
                    llm_down = llm_down or error is not None
                    if event is None:
                        print(f"[shift] {label}: nothing major")
                    else:
                        emit(event)
                        emitted += 1
                        note = (f", fallback: {event['data']['fallback_reason']}"
                                if event["data"]["fallback"] else "")
                        print(f"[shift] {label}: {len(event['data']['items'])} "
                              f"item(s) from {event['data']['candidates']} "
                              f"candidate(s){note}")
                except Exception as e:
                    # A bug here must not retry every pass and bill the API for
                    # it; the boundary is marked done below either way.
                    print(f"[warn] [shift] {label} failed "
                          f"({type(e).__name__}: {e})")
            self.kv.set(KV_NS, key, end)
        return emitted

    def _report(self, error):
        if self.health is None or self.summarizer is None:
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
                print(f"[warn] [shift] scheduler error ({type(e).__name__}: {e}); "
                      f"continuing")
            now = self.clock()
            due = next_boundary(now - SETTLE_S, self.cfg["times"], self.tz) + SETTLE_S
            # Capped, so a laptop waking from sleep or a clock step is noticed
            # within minutes rather than at the boundary after next.
            self.stop_event.wait(max(1.0, min(due - now, 600)))


# ---------------------------------------------------------------------------
# Dry run
# ---------------------------------------------------------------------------
def show_raw_responses(summarizer):
    """Print each endpoint's raw answer as it arrives. For the dry runs, since
    "nothing major" cannot otherwise be told apart from a response in the
    wrong shape or one citing bad refs."""
    providers = [summarizer.primary, summarizer.fallback] \
        if isinstance(summarizer, FallbackSummarizer) else [summarizer]
    for provider in providers:
        def complete_and_show(prompt, complete=provider.complete, model=provider.model):
            response = complete(prompt)
            print(f"Raw response from {model}:\n"
                  + json.dumps(response, indent=2)[:4000] + "\n")
            return response
        provider.complete = complete_and_show


def _read_only_log(path):
    """An EventLog over a read-only connection, safe beside a live scanner."""
    from store import EventLog
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return EventLog(SimpleNamespace(conn=conn, lock=threading.RLock()))


def main():
    parser = argparse.ArgumentParser(
        description="Dry-run a shift change summary. Writes and sends nothing.")
    parser.add_argument("--config", "-c", required=True)
    parser.add_argument("--stream", "-s", required=True)
    parser.add_argument("--end", help="Shift end, local 'YYYY-MM-DD HH:MM' "
                                      "(default: the latest boundary)")
    parser.add_argument("--no-llm", action="store_true",
                        help="Show candidates and the fallback summary only")
    parser.add_argument("--min-score", type=int)
    # Trying another provider should not mean editing the config the live
    # scanner reads.
    parser.add_argument("--base-url", help="Override shift_change.openai.base_url")
    parser.add_argument("--model", help="Override shift_change.openai.model")
    parser.add_argument("--api-key-env", metavar="VAR",
                        help="Read the API key from this environment variable")
    args = parser.parse_args()

    from scanner_transcribe_gpu import load_config
    config = load_config(args.config)
    cfg = config.get("shift_change")
    if cfg is None:
        # Tuning should not need the feature switched on in production first.
        with open(args.config) as f:
            raw = json.load(f).get("shift_change") or {}
        cfg = parse_config(dict(raw, enabled=True))
    if args.min_score is not None:
        cfg["min_score"] = args.min_score
    if args.base_url:
        cfg["base_url"] = args.base_url
    if args.model:
        cfg["model"] = args.model
    if args.api_key_env:
        cfg["api_key"] = os.environ.get(args.api_key_env, "")
        if not cfg["api_key"]:
            parser.error(f"{args.api_key_env} is not set")
    tz = ZoneInfo(cfg["timezone"])

    group = next((s["group"] for s in config["all_streams"]
                  if s["name"] == args.stream), None)
    if group is None:
        parser.error(f"no stream named {args.stream!r} in {args.config}")

    if args.end:
        end = datetime.strptime(args.end, "%Y-%m-%d %H:%M").replace(tzinfo=tz).timestamp()
    else:
        end = latest_boundary(time.time(), cfg["times"], tz)
    start = previous_boundary(end, cfg["times"], tz)

    log = _read_only_log(config["store"]["path"])
    shift_events = [e for _, e in log.window(start, end, group, args.stream, SOURCE_TYPES)]
    print(f"{args.stream} ({group}): {datetime.fromtimestamp(start, tz):%a %H:%M} – "
          f"{datetime.fromtimestamp(end, tz):%a %H:%M}, {len(shift_events)} event(s)\n")
    for c in cluster(shift_events):
        own = any(e["type"] in STREAM_OWN_TYPES for e in c)
        s, reasons = score(c, cfg["keywords"])
        mark = "*" if own and s >= cfg["min_score"] else " "
        first = datetime.fromtimestamp(event_epoch(c[0]), tz)
        print(f" {mark} {first:%H:%M} score {s:>3}  {len(c):>3} event(s)  "
              f"{'; '.join(reasons) if own else '(group events only)'}")
    print(f"\n * = candidate (min_score {cfg['min_score']})\n")

    summarizer = None
    if not args.no_llm:
        summarizer = make_summarizer(cfg)
        if summarizer is None:
            print("[warn] no API key (shift_change.openai.api_key) and no local "
                  "base_url; fallback only\n")
        else:
            print(f"LLM: {describe(summarizer)}\n")
            # The raw answer, since "nothing major" cannot otherwise be told
            # apart from a response in the wrong shape or citing bad refs.
            show_raw_responses(summarizer)
    event, error = summarize_shift(log, group, args.stream, start, end, cfg,
                                   summarizer, wait=time.sleep)
    if error is not None:
        print(f"[warn] LLM failed: {error}\n")
    if event is None:
        print("Nothing major: no summary would be posted.")
    else:
        print(event["render"]["discord"])
        print(f"\n({len(event['render']['discord'])} chars, id {event['id']})")


if __name__ == "__main__":
    main()
