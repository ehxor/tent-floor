"""
events.py — the structured event envelope.

Every emit site used to build a display string and throw the structure away.
A tone page knows its two frequencies, its lookup key, the matched unit and the
stream it came from; what left the process was "📟 Cowichan Valley PAGE:
634.1/600.9 → Honeymoon Bay Fire Department". Anyone building on Tent Floor had
to scrape that back apart.

This module is the surface they should build against instead. An event is a
dict with a fixed set of top-level fields and a per-type `data` payload:

    {
      "v": 1,
      "id": "01K2ZQ8XJ4M7VN0C3R5T9WBFHD",
      "ts": "2026-08-13T20:57:03.412Z",
      "type": "tone.page",
      "source": "tentfloor-01",
      "group": "vancouver-island",
      "stream": "Cowichan Valley",
      "tier": "public",
      "data": {...},
      "render": {"plain": "...", "discord": "..."}
    }

`render` carries the strings the terminal, Discord and the web UI already
display. It exists so those outputs keep working unchanged, and it is not part
of the stable contract — a consumer that parses it has reinvented the problem
this module exists to solve.

See docs/architecture.md.

Requirements:
    None (stdlib only)
"""

import hashlib
import os
import random
import socket
import threading
import time
from datetime import datetime, timezone

SCHEMA_VERSION = 1

# ---------------------------------------------------------------------------
# Event types
# ---------------------------------------------------------------------------
TRANSCRIPT_FINAL = "transcript.final"
TONE_PAGE = "tone.page"

CAD_INCIDENT_NEW = "cad.incident.new"
CAD_INCIDENT_CLEARED = "cad.incident.cleared"
CAD_UNIT_ADDED = "cad.unit.added"
CAD_UNIT_STATUS = "cad.unit.status"
CAD_NFR_INCIDENT = "cad.nfr.incident"

WILDFIRE_DECLARED = "wildfire.declared"
WILDFIRE_UPDATE = "wildfire.update"
WILDFIRE_REMOVED = "wildfire.removed"

# Health of a poller itself, rather than anything it observed. These exist
# because a poller that cannot reach its upstream had nowhere to say so: it
# printed to stderr and the process outlived the terminal that was reading it.
POLLER_ERROR = "poller.error"
POLLER_RECOVERED = "poller.recovered"

# The same for an audio stream. A feed that stops transcribing while the stream
# itself still plays online had the same problem: ffmpeg's stderr, the watchdog's
# restarts and whisper's failures all went to a terminal, so coming back days
# later left nothing to work out which of them it was. `data.component` says
# which stage failed — see STREAM_COMPONENTS.
STREAM_ERROR = "stream.error"
STREAM_RECOVERED = "stream.recovered"

# audio:      ffmpeg and the reader thread — connecting, stalls, exits, restarts.
# queue:      handing a finished transmission to the transcriber.
# transcribe: whisper itself.
STREAM_COMPONENTS = ("audio", "queue", "transcribe")

# The scanner process itself. An exception in the transcription loop used to
# print one line to a terminal and stop every feed and poller at once; the
# health log showed the last recoveries from before it died and nothing about
# the death. `process.started` is what tells "stopped" from "stopped and came
# back", so `store.py --health` can say which state it is in now.
PROCESS_STARTED = "process.started"
PROCESS_EXITED = "process.exited"

# Shift Change: a summary of one stream's major events over the shift that just
# ended, written at each shift boundary by shift_change.py. Derived, not
# observed — it is built from the events above, and cites them by ID.
SHIFT_SUMMARY = "shift.summary"

# A summary of one PulsePoint incident, written by incident_summary.py once the
# incident clears. Derived in the same way, and cites its events the same way.
INCIDENT_SUMMARY = "incident.summary"

# ---------------------------------------------------------------------------
# Tiers
#
# Sensitivity class, not an access level. The edge combines it with event age:
# `public` is readable by anyone at any depth, `sensitive` is readable
# unauthenticated only within the live window and needs a token beyond it.
#
# CAD and wildfire events are `public` because they are restructured from APIs
# the agencies already publish. Transcripts are `sensitive` because they are
# newly created — radio is broadcast and gone until we write it down. Tone pages
# are unit dispatch identifiers rather than incident detail, so they stay public.
# ---------------------------------------------------------------------------
TIER_PUBLIC = "public"
TIER_SENSITIVE = "sensitive"

# Event type -> the `type` field the v0 Worker feed expects. The web UI keys its
# CSS and its label map off these, so they have to survive until /lines is
# retired. Nothing new should be added here.
LEGACY_LINE_TYPES = {
    TRANSCRIPT_FINAL: "transcript",
    TONE_PAGE: "tone",
    CAD_INCIDENT_NEW: "pulsepoint",
    CAD_INCIDENT_CLEARED: "pulsepoint",
    CAD_UNIT_ADDED: "pulsepoint",
    CAD_UNIT_STATUS: "pulsepoint",
    CAD_NFR_INCIDENT: "nanaimo_fire",
    WILDFIRE_DECLARED: "bc_wildfire",
    WILDFIRE_UPDATE: "bc_wildfire",
    WILDFIRE_REMOVED: "bc_wildfire",
}

# Poller `type` values -> envelope types. The pollers still speak their own
# vocabulary internally; Phase 1 moves them onto the reconciler and this
# translation moves with them.
POLLER_EVENT_TYPES = {
    "new_incident": CAD_INCIDENT_NEW,
    "incident_cleared": CAD_INCIDENT_CLEARED,
    "unit_added": CAD_UNIT_ADDED,
    "unit_status_change": CAD_UNIT_STATUS,
    "nanaimo_fire_incident": CAD_NFR_INCIDENT,
    "wildfire_declared": WILDFIRE_DECLARED,
    "wildfire_update": WILDFIRE_UPDATE,
    "wildfire_removed": WILDFIRE_REMOVED,
}


# ---------------------------------------------------------------------------
# Time
# ---------------------------------------------------------------------------
def utc_now():
    """RFC3339 UTC with milliseconds.

    Every timestamp in the system used to be datetime.now().strftime("%H:%M:%S")
    — local, no date, no zone. Consumers could not order events across midnight,
    survive the DST transition, or line events up against anything external.
    """
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def local_clock():
    """Wall-clock time for terminal output. Display only — never in an event."""
    return datetime.now().strftime("%H:%M:%S")


# ---------------------------------------------------------------------------
# Identity
#
# ULID: 48 bits of millisecond timestamp then 80 bits of randomness, Crockford
# base32. Lexicographic sort matches time order, which is what makes it usable
# as a replay cursor. Within a millisecond the random field is incremented
# rather than redrawn, so IDs minted in a tight loop still sort in emit order.
# ---------------------------------------------------------------------------
_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
_ulid_lock = threading.Lock()
_ulid_last_ms = 0
_ulid_last_rand = 0


def _encode(value, length):
    out = []
    for _ in range(length):
        out.append(_CROCKFORD[value & 0x1F])
        value >>= 5
    return "".join(reversed(out))


def ulid_for(ms, key):
    """A ULID that is a pure function of a millisecond timestamp and a key.

    For events that a rerun must not duplicate: the log is idempotent on ID, so
    deriving the ID from what the event *is* makes appending it twice a no-op.
    """
    rand = int.from_bytes(hashlib.sha256(key.encode("utf-8")).digest()[:10], "big")
    return _encode(ms, 10) + _encode(rand, 16)


def new_ulid():
    global _ulid_last_ms, _ulid_last_rand
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    with _ulid_lock:
        if now_ms == _ulid_last_ms:
            # Same millisecond: increment instead of redrawing so ordering holds.
            _ulid_last_rand = (_ulid_last_rand + 1) & ((1 << 80) - 1)
        else:
            _ulid_last_ms = now_ms
            _ulid_last_rand = random.getrandbits(80)
        ms, rand = _ulid_last_ms, _ulid_last_rand
    return _encode(ms, 10) + _encode(rand, 16)


_source_name = None


def source_name():
    """Identifies the capture host, so a second box can publish into one feed."""
    global _source_name
    if _source_name is None:
        _source_name = os.environ.get("TENTFLOOR_SOURCE") or socket.gethostname()
    return _source_name


# ---------------------------------------------------------------------------
# Envelope
# ---------------------------------------------------------------------------
def envelope(event_type, data, group, stream=None, tier=TIER_PUBLIC,
             render_plain="", render_discord="", ts=None):
    """Build an event. `ts` defaults to now, and is passed in only when the
    producer already captured a more accurate time than the emit site."""
    return {
        "v": SCHEMA_VERSION,
        "id": new_ulid(),
        "ts": ts or utc_now(),
        "type": event_type,
        "source": source_name(),
        "group": group,
        "stream": stream,
        "tier": tier,
        "data": data,
        "render": {"plain": render_plain, "discord": render_discord},
    }


def legacy_line_type(event):
    """The v0 feed's `type` field. Unknown types degrade to "transcript", which
    is what the web UI already falls back to for anything it does not label."""
    return LEGACY_LINE_TYPES.get(event["type"], "transcript")


# ---------------------------------------------------------------------------
# Constructors
#
# The render strings below reproduce the previous output byte for byte. Changing
# them changes what Discord and the web UI display.
# ---------------------------------------------------------------------------
def transcript(group, stream, text, duration_s, engine="whisper.cpp",
               model=None, latency_s=None, audio=None):
    data = {
        "text": text,
        "duration_s": round(duration_s, 3),
        "engine": engine,
        "model": model,
    }
    if latency_s is not None:
        # Not part of the event's meaning — kept for spotting a GPU falling behind.
        data["latency_s"] = round(latency_s, 3)
    if audio is not None:
        data["audio"] = audio
    return envelope(
        TRANSCRIPT_FINAL, data, group, stream=stream, tier=TIER_SENSITIVE,
        render_plain=f"📻 {stream} ({duration_s:.1f}s): {text}",
        render_discord=f"📻 **{stream}** ({duration_s:.1f}s): {text}",
    )


def audio_ref(clip, url=None):
    """The `audio` block for a transcript, built from a clips.ClipStore record.

    `url` stays None until there is somewhere to serve clips from. The field is
    present from the start so consumers can code against its presence rather
    than against a schema change later, and because an expired or unserved clip
    is a normal state rather than a missing field.

    The local path is deliberately not included: it is meaningless off this host
    and would leak the filesystem layout to every subscriber. The id is the
    sha256 of the audio, so it identifies the clip wherever it ends up.
    """
    return {
        "id": clip["id"],
        "codec": clip["codec"],
        "duration_s": clip["duration_s"],
        "bytes": clip["bytes"],
        "expires_at": datetime.fromtimestamp(
            clip["expires_at"], tz=timezone.utc).isoformat(
                timespec="seconds").replace("+00:00", "Z"),
        "url": url,
    }


def tone_page(group, stream, tone_event):
    """`tone_event` is a TwoToneDetector event: tone_a, tone_b, key, unit."""
    unit = tone_event.get("unit")
    display = unit or "UNKNOWN (logged)"
    data = {
        "tone_key": tone_event["key"],
        "tone_a_hz": tone_event["tone_a"],
        "tone_b_hz": tone_event["tone_b"],
        "unit": unit,
        "known": unit is not None,
    }
    return envelope(
        TONE_PAGE, data, group, stream=stream, tier=TIER_PUBLIC,
        render_plain=f"📟 {stream} PAGE: {tone_event['key']} → {display}",
        render_discord=f"📟 **{stream}** PAGE: {tone_event['key']} → {display}",
    )


def poller(group, poller_event, render_plain, render_discord):
    """Wrap a poller event. The payload is carried through as-is minus its
    internal `type` tag, which the envelope's own type replaces.

    Phase 1 moves the pollers onto the shared reconciler and they will build
    envelopes directly; until then this preserves every field they already
    produce — incident ids, unit lists, coordinates, fire size — all of which
    the display string was discarding.
    """
    raw_type = poller_event.get("type", "")
    event_type = POLLER_EVENT_TYPES.get(raw_type)
    if event_type is None:
        raise ValueError(f"unmapped poller event type: {raw_type!r}")
    data = {k: v for k, v in poller_event.items() if k != "type"}
    return envelope(
        event_type, data, group, stream=None, tier=TIER_PUBLIC,
        render_plain=render_plain, render_discord=render_discord,
    )


# ---------------------------------------------------------------------------
# Poller health
#
# Everything above describes what a poller saw. This describes whether it saw
# anything at all, which until now was only ever a line on stderr. PulsePoint
# went behind a WAF and started answering every poll with an empty challenge
# response for eight days; the poller reported that as "no data returned (try
# again)" into a pipe nobody was reading, and the first anyone knew of it was
# noticing the feed had gone quiet.
# ---------------------------------------------------------------------------

# A poller failing every 30s would write 2,880 rows a day, so an unchanged
# failure is re-recorded on this interval rather than every poll. It matches
# outputs.FAILURE_REWARN_S, which solves the same problem for deliveries.
HEALTH_REWARN_S = 300


def _duration(seconds):
    """Compact human duration for a render string."""
    seconds = int(seconds)
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m{seconds % 60:02d}s"
    if seconds < 86400:
        return f"{seconds // 3600}h{(seconds % 3600) // 60:02d}m"
    return f"{seconds // 86400}d{(seconds % 86400) // 3600:02d}h"


class Health:
    """Turns a component's per-attempt outcome into a few durable events.

    The policy between "one row per failed attempt" and "one row and then
    silence forever":

      * the first failure of a run is recorded immediately,
      * a failure of a *different* kind ends the current run and starts a
        new one, so a WAF block that follows a week of timeouts is visible
        as its own thing rather than folded into the timeouts,
      * an unchanged failure is re-recorded every `rewarn_s`, so a long
        outage leaves a trail with a length instead of a single old row,
      * the first success after a run records how long the outage lasted
        and how many attempts it swallowed.

    `emit` takes a callable rather than a store.EventLog so this module stays
    stdlib-only and store.py keeps not importing it. Pass `log.append`.

    Subclasses name the event types and the identity fields that say *what*
    is failing; those fields lead every event's `data`.

    Thread-safe: a stream is reported on from its reader thread, the watchdog
    and the transcription loop.
    """

    error_type = None
    recovered_type = None

    def __init__(self, identity, label, group=None, stream=None, emit=None,
                 rewarn_s=HEALTH_REWARN_S, clock=time.monotonic):
        self.identity = identity
        self.label = label
        self.group = group
        self.stream = stream
        self.emit = emit
        self.rewarn_s = rewarn_s
        self.clock = clock
        self.kind = None            # failure kind of the open run; None = healthy
        self.detail = None
        self.consecutive = 0
        self.since = None           # RFC3339 of the run's first failure
        self._since_mono = None
        self._last_report_mono = None
        self._lock = threading.Lock()

    @property
    def failing(self):
        return self.kind is not None

    def _publish(self, event):
        if self.emit is not None:
            self.emit(event)
        return event

    def failed(self, kind, detail, retryable=True, context=None):
        """Record one failed attempt. Returns the event if one was emitted.

        Returns None when the failure was folded into the open run, which is
        the common case — the caller should treat None as "already known",
        not as "nothing happened".

        `context` is merged into the event's data — evidence that only exists
        at the moment of failure, such as the last lines ffmpeg wrote.
        """
        with self._lock:
            now = self.clock()
            if kind != self.kind:
                self.kind = kind
                self.consecutive = 0
                self.since = utc_now()
                self._since_mono = now
                self._last_report_mono = None
            self.detail = detail
            self.consecutive += 1

            if (self._last_report_mono is not None
                    and now - self._last_report_mono < self.rewarn_s):
                return None
            self._last_report_mono = now

            elapsed = now - self._since_mono
            if self.consecutive == 1:
                plain = f"⚠️  {self.label}: {detail}"
            else:
                plain = (f"⚠️  {self.label}: {detail} "
                         f"(×{self.consecutive} over {_duration(elapsed)})")
            data = dict(self.identity)
            data.update({
                "kind": kind,
                "detail": detail,
                "retryable": retryable,
                "consecutive": self.consecutive,
                "since": self.since,
                "failing_for_s": round(elapsed, 3),
            })
            if context:
                data.update(context)
            event = envelope(
                self.error_type, data, self.group, stream=self.stream,
                tier=TIER_SENSITIVE, render_plain=plain, render_discord=plain)
        return self._publish(event)

    def ok(self):
        """Record a success. Returns a recovery event, or None if the
        component was already healthy."""
        with self._lock:
            if self.kind is None:
                return None

            elapsed = self.clock() - self._since_mono
            kind, consecutive, since = self.kind, self.consecutive, self.since
            self.kind = self.detail = self.since = None
            self._since_mono = self._last_report_mono = None
            self.consecutive = 0

            plain = (f"✅ {self.label}: recovered after {consecutive} "
                     f"failure(s) over {_duration(elapsed)} ({kind})")
            data = dict(self.identity)
            data.update({
                "kind": kind,
                "consecutive": consecutive,
                "since": since,
                "outage_s": round(elapsed, 3),
            })
            event = envelope(
                self.recovered_type, data, self.group, stream=self.stream,
                tier=TIER_SENSITIVE, render_plain=plain, render_discord=plain)
        return self._publish(event)


class PollerHealth(Health):
    """Health of one poller against one upstream target."""

    error_type = POLLER_ERROR
    recovered_type = POLLER_RECOVERED

    def __init__(self, poller, target=None, group=None, emit=None,
                 rewarn_s=HEALTH_REWARN_S, clock=time.monotonic):
        self.poller = poller
        self.target = target
        label = f"{poller} {target}" if target else poller
        super().__init__({"poller": poller, "target": target}, label,
                         group=group, emit=emit, rewarn_s=rewarn_s, clock=clock)


class StreamHealth(Health):
    """Health of one stage of one audio stream's path to a transcript.

    One instance per (stream, component), so an ffmpeg that keeps dying and a
    whisper that keeps timing out are separate runs with separate recoveries
    rather than one interrupting the other.
    """

    error_type = STREAM_ERROR
    recovered_type = STREAM_RECOVERED

    def __init__(self, stream, component, group=None, emit=None,
                 rewarn_s=HEALTH_REWARN_S, clock=time.monotonic):
        if component not in STREAM_COMPONENTS:
            raise ValueError(f"unknown stream component: {component!r}")
        self.component = component
        super().__init__({"component": component}, f"{stream} {component}",
                         group=group, stream=stream, emit=emit,
                         rewarn_s=rewarn_s, clock=clock)


# ---------------------------------------------------------------------------
# Process lifecycle
# ---------------------------------------------------------------------------
def process_started(pid=None):
    pid = os.getpid() if pid is None else pid
    return envelope(
        PROCESS_STARTED, {"pid": pid}, None, tier=TIER_SENSITIVE,
        render_plain=f"▶️  scanner started (pid {pid})",
        render_discord=f"▶️  scanner started (pid {pid})")


def process_exited(reason, detail=None, exit_code=0, traceback=None,
                   uptime_s=None, pid=None):
    """`reason` is what ended it: "signal", "fatal_error" or "main_loop_ended".
    `traceback` is the formatted lines of a fatal exception — the one piece of
    evidence that used to exist only in the terminal that printed it."""
    pid = os.getpid() if pid is None else pid
    data = {
        "pid": pid,
        "reason": reason,
        "detail": detail,
        "exit_code": exit_code,
    }
    if uptime_s is not None:
        data["uptime_s"] = round(uptime_s, 3)
    if traceback:
        data["traceback"] = list(traceback)
    plain = f"⏹️  scanner exited ({reason}"
    if detail:
        plain += f": {detail}"
    plain += f", code {exit_code}"
    if uptime_s is not None:
        plain += f", up {_duration(uptime_s)}"
    plain += ")"
    return envelope(PROCESS_EXITED, data, None, tier=TIER_SENSITIVE,
                    render_plain=plain, render_discord=plain)
