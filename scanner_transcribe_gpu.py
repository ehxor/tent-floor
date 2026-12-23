#!/usr/bin/env python3
"""
scanner_transcribe.py — Live-transcribe multiple scanner audio streams
                        using whisper.cpp with group-based configuration.

Usage:
    # Config file mode (recommended)
    python scanner_transcribe.py --config config.json

    # Quick single-stream mode (still works)
    python scanner_transcribe.py https://icecast0.scanbc.com/nanaimo

Broadcastify premium "Static URL" streams
(https://audio.broadcastify.com/<FEEDID>.mp3) additionally require
BROADCASTIFY_USERNAME and BROADCASTIFY_PASSWORD in the environment.

See config.example.json for the full config format with groups, pollers,
and per-group outputs (Discord webhooks + web feed URLs).

Requirements:
    pip install numpy
    pip install cryptography  (only if using PulsePoint poller)
    System: ffmpeg installed
    whisper.cpp built with -DGGML_VULKAN=ON or -DGGML_METAL=ON
"""

import sys
import subprocess
import signal
import time
import argparse
import json
import re
import threading
import queue
import tempfile
import traceback
import struct
import os
import select
import base64
import socket
import urllib.error
import urllib.request
import uuid
from collections import deque
import numpy as np
from pathlib import Path
from urllib.parse import urlparse

import events
import clips
import outputs
import incident_summary
import shift_change
from store import DEFAULT_DB_PATH, DEFAULT_RETENTION_DAYS, Store

# ---------------------------------------------------------------------------
# Config — tweak these to taste
# ---------------------------------------------------------------------------
SAMPLE_RATE = 16000
BEAM_SIZE = 3
SPECTRAL_FLUX_THRESHOLD = 0.5

# Transmission-aware chunking
MINI_CHUNK_MS = 250
SILENCE_TO_SPLIT_MS = 600
MAX_TRANSMISSION_S = 30
MIN_TRANSMISSION_S = 1.0
PRE_SPEECH_PADDING_MS = 250

# Stream management
STREAM_RESTART_S = 36 * 3600
STREAM_HEALTH_CHECK_S = 30

# Liveness for monitoring. The heartbeat is a kv row rather than an event, so
# it does not add ~2,900 rows a day to the log; admin_ui.py's /healthz reads it.
HEARTBEAT_INTERVAL_S = 30
# How long a stream may go without a transcript before /healthz calls it
# silent, unless its config sets `silence_alert_minutes`. Radio is quiet at
# night, so this has to clear the longest normal lull, not the typical one.
DEFAULT_SILENCE_ALERT_MIN = 240

# Read timeout - how long to wait for data before considering stream stalled
READ_TIMEOUT_S = 5.0
MAX_CONSECUTIVE_TIMEOUTS = 10  # After this many timeouts, restart stream
STARTUP_GRACE_PERIOD_S = 15  # Time allowed for new stream to produce first data
STREAM_LIVENESS_TIMEOUT_S = 60  # Max time without data before restarting verified stream

# Hallucination filter (loaded from hallucinations.txt, reloaded hourly)
HALLUCINATIONS = set()

STREAM_COLORS = [
    "\033[96m", "\033[93m", "\033[92m", "\033[95m",
    "\033[91m", "\033[94m", "\033[97m", "\033[33m",
]
COLOR_RESET = "\033[0m"
COLOR_BOLD = "\033[1m"
# ---------------------------------------------------------------------------


# ===================================================================
# Output helpers
# ===================================================================
def _post_inline(url, payload, headers):
    """Blocking POST used only when the event log is unavailable.

    With a log, delivery belongs to the workers in outputs.py. Without one
    (--no-store, or a store that failed to open) there is nowhere to queue, so
    the old inline behaviour is kept as the degraded path — including its habit
    of swallowing failures, because there is no cursor to retry from.
    """
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers)
    try:
        urllib.request.urlopen(req, timeout=5)
    except Exception:
        pass


class GroupOutputs:
    """Holds output destinations for a group."""
    def __init__(self, discord_webhook=None, feed_url=None, feed_token=None,
                 event_log=None, manager=None):
        self.discord_webhook = discord_webhook
        self.feed_url = feed_url
        self.feed_token = feed_token or ""
        self.event_log = event_log
        self.manager = manager

    def emit(self, event):
        """Record a structured event. Delivery is somebody else's problem.

        This runs on the transcription thread, so it must not block on a
        network call — that coupling is what let a slow Discord webhook back up
        the audio queue and cost transmissions that were never transcribed. An
        append is a local sqlite write; the workers take it from there.
        """
        if self.event_log is not None:
            try:
                self.event_log.append(event)
                if self.manager is not None:
                    self.manager.notify(event.get("group"))
                return
            except Exception as e:
                # Falling through to an inline send is worse than queueing, but
                # better than dropping the event entirely.
                print(f"[warn] event log append failed "
                      f"({type(e).__name__}: {e}); sending inline")
        self._send_inline(event)

    def _send_inline(self, event):
        # The workers skip these; this path has to skip them too, or --no-store
        # and a failed append would start announcing events that have never
        # been announced.
        if event["type"] in outputs.SUPPRESSED_TYPES:
            return
        if self.discord_webhook:
            _post_inline(self.discord_webhook,
                         {"content": event["render"]["discord"]},
                         {"Content-Type": "application/json",
                          "User-Agent": "ScannerFeed/1.0"})
        if self.feed_url and event["type"] not in outputs.FeedDestination.excluded_types:
            _post_inline(self.feed_url.rstrip("/") + "/ingest",
                         {"line": event["render"]["plain"],
                          "type": events.legacy_line_type(event)},
                         {"Content-Type": "application/json",
                          "Authorization": f"Bearer {self.feed_token}",
                          "User-Agent": "ScannerFeed/1.0"})


# ===================================================================
# Jargon
# ===================================================================
def load_jargon(jargon_path):
    if not jargon_path:
        return None
    path = Path(jargon_path)
    if not path.exists():
        print(f"[warn] Jargon file not found: {jargon_path}")
        return None
    terms = []
    for line in path.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            terms.append(line)
    if not terms:
        return None
    prompt = "Transcript of emergency radio dispatch. Common terms: " + ", ".join(terms) + "."
    if len(prompt) > 800:
        prompt = prompt[:800].rsplit(",", 1)[0] + "."
    return prompt


def load_hallucinations(path="hallucinations.txt"):
    """Load hallucination filter phrases from text file (one per line)."""
    try:
        p = Path(path)
        if not p.exists():
            return {
                ".", "..", "...", "Thank you.", "Thanks for watching!",
                "Thank you for watching!", "Please subscribe.", "Thanks for listening.",
                "you", "You", "Bye.", "Bye-bye.", "Thank you for watching.",
                "I'm sorry.", "Okay.", "Oh.", "Hmm.", "Ah.",
            }
        return set(line.strip() for line in p.read_text().splitlines() if line.strip())
    except Exception as e:
        print(f"[warn] Failed to load hallucinations: {e}")
        return set()


# ===================================================================
# VAD — spectral flux
# ===================================================================
def has_speech(audio_np, sample_rate=SAMPLE_RATE, debug=False):
    window_size = int(sample_rate * 0.025)
    hop_size = int(sample_rate * 0.010)
    spectra = []
    for start in range(0, len(audio_np) - window_size, hop_size):
        window = audio_np[start:start + window_size]
        mag = np.abs(np.fft.rfft(window * np.hanning(window_size)))
        spectra.append(mag)
    if len(spectra) < 2:
        if debug:
            print(f"  [vad] insufficient_spectra: len={len(spectra)}, audio_len={len(audio_np)}")
        return False
    flux_values = []
    for i in range(1, len(spectra)):
        diff = spectra[i] - spectra[i - 1]
        flux_values.append(np.sum(np.maximum(diff, 0)))
    if len(flux_values) == 0:
        if debug:
            print(f"  [vad] empty_flux_values (audio_len={len(audio_np)})")
        return False
    avg_flux = np.mean(flux_values)
    if np.isnan(avg_flux):
        if debug:
            print(f"  [vad] nan_flux_result")
        return False
    #if debug:
    #    print(f"  [vad] spectral_flux={avg_flux:.4f}")
    return avg_flux > SPECTRAL_FLUX_THRESHOLD


# ===================================================================
# Audio helpers
# ===================================================================
def pcm_to_wav_bytes(audio_np):
    pcm_int16 = (audio_np * 32767).astype(np.int16)
    num_samples = len(pcm_int16)
    data_size = num_samples * 2
    buf = bytearray()
    buf.extend(b"RIFF")
    buf.extend(struct.pack("<I", 36 + data_size))
    buf.extend(b"WAVE")
    buf.extend(b"fmt ")
    buf.extend(struct.pack("<I", 16))
    buf.extend(struct.pack("<H", 1))
    buf.extend(struct.pack("<H", 1))
    buf.extend(struct.pack("<I", SAMPLE_RATE))
    buf.extend(struct.pack("<I", SAMPLE_RATE * 2))
    buf.extend(struct.pack("<H", 2))
    buf.extend(struct.pack("<H", 16))
    buf.extend(b"data")
    buf.extend(struct.pack("<I", data_size))
    buf.extend(pcm_int16.tobytes())
    return bytes(buf)


def clean_whisper_output(stdout):
    """whisper's text output, one segment per line, as one line of transcript.

    whisper-cli and whisper-server print the same format, and both go through
    here so the same audio comes back as the same text whichever ran it.
    """
    lines = []
    for line in stdout.splitlines():
        text = line.strip()
        if text.startswith("[") and "-->" in text:
            bracket_end = text.rfind("]")
            if bracket_end >= 0:
                text = text[bracket_end + 1:].strip()
        text = re.sub(r'\*[^*]+\*', '', text).strip()
        text = re.sub(r'\[[^\]]*\]', '', text).strip()
        text = re.sub(r'\([^)]*\)', '', text).strip()
        # What is left of a split character is noise, not text.
        text = text.replace("�", "").strip()
        if text and text not in HALLUCINATIONS:
            lines.append(text)
    return " ".join(lines)


def transcribe_chunk(whisper_bin, model_path, wav_bytes, prompt=None, beam_size=BEAM_SIZE,
                     on_error=None):
    """Returns the transcript, "" when there was nothing transcribable, or None
    when whisper itself failed.

    The caller has to tell those last two apart: "nothing was said" means the
    audio is not worth keeping, while "whisper crashed or hung" means it is
    exactly the audio worth keeping. Collapsing both to "" deletes the clip in
    the case the clip exists for.

    `on_error(kind, detail)` is called before returning None, so the caller can
    record why rather than only that.
    """
    tmp = tempfile.NamedTemporaryFile(suffix=".wav", delete=False)
    try:
        tmp.write(wav_bytes)
        tmp.close()
        cmd = [whisper_bin, "--model", model_path, "--file", tmp.name,
               "--language", "en", "--beam-size", str(beam_size), "--no-timestamps"]
        if prompt:
            cmd.extend(["--prompt", prompt])
        # Not text=True: that decodes strictly, and whisper.cpp prints tokens
        # byte by byte, so a multi-byte character split across two tokens is
        # invalid UTF-8. A UnicodeDecodeError escaping here would stop the whole
        # scanner over one transmission — the likeliest cause of an outage
        # that left a whisper run with neither a transcript nor an error.
        result = subprocess.run(cmd, capture_output=True, encoding="utf-8",
                                errors="replace", timeout=60)
        if result.returncode != 0:
            print(f"[debug] whisper failed (code {result.returncode}): {result.stderr.strip()}")
            if on_error is not None:
                # whisper's stderr is mostly model-loading chatter; the cause is
                # at the end.
                tail = result.stderr.strip().splitlines()[-5:]
                on_error("whisper_exit",
                         f"whisper exited {result.returncode}: " + " | ".join(tail))
            return None
        return clean_whisper_output(result.stdout)
    except subprocess.TimeoutExpired:
        print(f"[debug] whisper timeout (>60s)")
        if on_error is not None:
            on_error("whisper_timeout", "whisper did not finish within 60s")
        return None
    except Exception as e:
        # A spawn failure (fd or process limits) or anything else unforeseen
        # is a failed transcription, not a reason to stop transcribing.
        print(f"[debug] whisper failed ({type(e).__name__}: {e})")
        if on_error is not None:
            on_error("whisper_failed", f"{type(e).__name__}: {e}")
        return None
    finally:
        os.unlink(tmp.name)


# ===================================================================
# Degenerate output: "... ... ..." from clear speech
# ===================================================================
# Beam search occasionally locks onto " ..." on a long transmission and
# repeats it until end-of-text: 17 tokens of dots from 22s of clear speech.
# whisper.cpp's own guard against repetition (temperature fallback on low
# entropy) only looks at outputs over 32 tokens, and the dots are confident
# enough to pass the logprob check, so whisper accepts them first time.
# A different beam width decodes the same audio cleanly, so retry with one.
DEGENERATE_RETRY_BEAMS = (5, 1)


def is_degenerate(text):
    """Text with no letters or digits at all: whisper heard something but
    produced only punctuation. Not "" — that is a verdict of silence."""
    return bool(text) and not any(c.isalnum() for c in text)


def transcribe_with_retry(run, beam_size=BEAM_SIZE, retry_beams=DEGENERATE_RETRY_BEAMS):
    """run(beam_size) -> text / "" / None, as transcribe_chunk returns.

    Retries degenerate output at each of retry_beams until one gives real
    text. If none does, or whisper fails on a retry, the original output is
    returned: it still carries the clip to the feed, where it can be played,
    instead of "" condemning speech as silence.
    """
    text = run(beam_size)
    if not is_degenerate(text):
        return text
    for beam in retry_beams:
        if beam == beam_size:
            continue
        print(f"[warn] whisper gave only punctuation at beam {beam_size}; "
              f"retrying at beam {beam}")
        retry = run(beam)
        if retry is None:
            break
        if retry and not is_degenerate(retry):
            return retry
    return text


# ===================================================================
# whisper-server: the model stays loaded between transmissions
# ===================================================================
# whisper-cli loads large-v3 from disk on every call. On Jarvis that is ~2.1s
# of a typical ~2.4s transmission, so ~90% of the transcription worker's time
# went to loading the model, not running it. whisper-server loads it once.
WHISPER_SERVER_PORT = 8178
WHISPER_SERVER_TIMEOUT_S = 60
# A server that will not come up (port taken, bad model) is retried this often
# rather than on every transmission; whisper-cli carries the load meanwhile.
WHISPER_SERVER_RESTART_S = 30


class WhisperServerUnreachable(Exception):
    """Nothing answered: the server is down, not the transmission bad.
    The caller can retry this audio elsewhere without double-spending."""


def _multipart(fields, file_field, filename, file_bytes):
    boundary = uuid.uuid4().hex
    body = bytearray()
    for name, value in fields.items():
        body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                 f"name=\"{name}\"\r\n\r\n{value}\r\n").encode("utf-8")
    body += (f"--{boundary}\r\nContent-Disposition: form-data; name=\"{file_field}\"; "
             f"filename=\"{filename}\"\r\nContent-Type: audio/wav\r\n\r\n").encode("utf-8")
    body += file_bytes
    body += f"\r\n--{boundary}--\r\n".encode("utf-8")
    return bytes(body), f"multipart/form-data; boundary={boundary}"


def transcribe_chunk_server(server_url, wav_bytes, prompt=None, beam_size=BEAM_SIZE,
                            on_error=None, timeout=WHISPER_SERVER_TIMEOUT_S):
    """transcribe_chunk against a running whisper-server, with the same
    contract: text, "" for nothing transcribable, None when whisper failed.

    Raises WhisperServerUnreachable when no server answered, so the caller
    can fall back to whisper-cli instead of losing the transmission to an
    outage of the server rather than of whisper.
    """
    # best_of is sent because the server's default (2) is not whisper-cli's
    # (5); it only matters when decoding falls back to sampling, but the two
    # paths should decode identically.
    fields = {"response_format": "text", "language": "en", "no_timestamps": "true",
              "beam_size": str(beam_size), "best_of": "5"}
    if prompt:
        fields["prompt"] = prompt
    body, content_type = _multipart(fields, "file", "chunk.wav", wav_bytes)
    req = urllib.request.Request(server_url, data=body,
                                 headers={"Content-Type": content_type})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace").strip()[:200]
        print(f"[debug] whisper-server failed (HTTP {e.code}): {detail}")
        if on_error is not None:
            on_error("whisper_exit", f"whisper-server HTTP {e.code}: {detail}")
        return None
    except (TimeoutError, socket.timeout):
        print(f"[debug] whisper-server timeout (>{timeout}s)")
        if on_error is not None:
            on_error("whisper_timeout", f"whisper-server did not answer within {timeout}s")
        return None
    except (urllib.error.URLError, ConnectionError) as e:
        reason = getattr(e, "reason", e)
        if isinstance(reason, (TimeoutError, socket.timeout)):
            print(f"[debug] whisper-server timeout (>{timeout}s)")
            if on_error is not None:
                on_error("whisper_timeout", f"whisper-server did not answer within {timeout}s")
            return None
        raise WhisperServerUnreachable(str(reason)) from e
    except Exception as e:
        print(f"[debug] whisper-server failed ({type(e).__name__}: {e})")
        if on_error is not None:
            on_error("whisper_failed", f"{type(e).__name__}: {e}")
        return None
    # Decoded leniently for the same reason as whisper-cli's stdout: tokens
    # are bytes, and a character split across two is invalid UTF-8.
    return clean_whisper_output(raw.decode("utf-8", errors="replace"))


class WhisperServer:
    """A whisper-server child process, with whisper-cli as the fallback.

    The server is an optimisation, never a dependency: until it answers
    /health, after it dies, or while it is restarting, transcribe() runs
    whisper-cli exactly as before. A transmission is only lost to whisper
    failing on it, never to the server being down.

    A server that times out is killed and restarted rather than reused: it
    transcribes under one lock, so a wedged request would stall every one
    after it.
    """

    def __init__(self, server_bin, whisper_bin, model_path, port=WHISPER_SERVER_PORT,
                 threads=4):
        self.server_bin = server_bin
        self.whisper_bin = whisper_bin
        self.model_path = model_path
        self.port = port
        self.threads = threads
        self.base_url = f"http://127.0.0.1:{port}"
        self.proc = None
        self.stderr_tail = StderrTail()
        self.ready = False
        self.last_start = 0.0
        self.fallbacks = 0

    def start(self):
        self.stop()
        cmd = [self.server_bin, "--model", self.model_path, "--host", "127.0.0.1",
               "--port", str(self.port), "--threads", str(self.threads),
               "--language", "en", "--no-timestamps"]
        self.last_start = time.monotonic()
        self.ready = False
        try:
            self.proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                                         stderr=subprocess.PIPE)
        except OSError as e:
            print(f"[warn] whisper-server did not start ({e}); using whisper-cli")
            self.proc = None
            return
        self.stderr_tail = StderrTail()
        threading.Thread(target=_drain_stderr, args=(self.proc, self.stderr_tail),
                         daemon=True).start()

    def stop(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.proc = None
        self.ready = False

    def _healthy(self, timeout=0.5):
        try:
            with urllib.request.urlopen(self.base_url + "/health", timeout=timeout) as resp:
                return resp.status == 200
        except Exception:
            return False

    def wait_ready(self, timeout=120):
        """Block until the model is loaded, for startup; False on giving up."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc is None or self.proc.poll() is not None:
                return False
            if self._healthy():
                self.ready = True
                return True
            time.sleep(0.25)
        return False

    def _usable(self):
        if self.ready and self.proc is not None and self.proc.poll() is None:
            return True
        if self.proc is not None and self.proc.poll() is None:
            # Started but not yet answering: model still loading.
            self.ready = self._healthy()
            return self.ready
        # Dead or never started. Restart, but not more often than
        # WHISPER_SERVER_RESTART_S, so a server that cannot bind its port
        # does not cost a spawn per transmission.
        if time.monotonic() - self.last_start >= WHISPER_SERVER_RESTART_S:
            if self.proc is not None:
                tail = " | ".join(self.stderr_tail.snapshot()[-3:])
                print(f"[warn] whisper-server exited {self.proc.returncode}; "
                      f"restarting ({tail})")
            self.start()
        return False

    def transcribe(self, wav_bytes, prompt=None, beam_size=BEAM_SIZE, on_error=None):
        if self._usable():
            server_errors = []
            try:
                text = transcribe_chunk_server(
                    self.base_url + "/inference", wav_bytes, prompt=prompt,
                    beam_size=beam_size,
                    on_error=lambda k, d: server_errors.append((k, d)))
            except WhisperServerUnreachable as e:
                print(f"[warn] whisper-server unreachable ({e}); "
                      f"falling back to whisper-cli")
                self.ready = False
            else:
                if server_errors and server_errors[0][0] == "whisper_timeout":
                    print("[warn] whisper-server timed out; restarting it")
                    self.start()
                if on_error is not None:
                    for kind, detail in server_errors:
                        on_error(kind, detail)
                return text
        self.fallbacks += 1
        return transcribe_chunk(self.whisper_bin, self.model_path, wav_bytes,
                                prompt=prompt, beam_size=beam_size, on_error=on_error)


# ===================================================================
# FFmpeg + transmission-aware chunking
# ===================================================================
# Lines of ffmpeg stderr kept per process. ffmpeg runs at -loglevel warning, so
# this is the reconnect attempts and HTTP errors leading up to a failure.
FFMPEG_STDERR_TAIL = 20


class StderrTail:
    """The last lines a process wrote. Appended by its drain thread and read
    by the watchdog, so both go through the lock — copying a deque while it is
    appended to raises."""

    def __init__(self, maxlen=FFMPEG_STDERR_TAIL):
        self._lines = deque(maxlen=maxlen)
        self._lock = threading.Lock()

    def append(self, line):
        with self._lock:
            self._lines.append(line)

    def snapshot(self):
        with self._lock:
            return list(self._lines)


def _drain_stderr(proc, tail):
    """Read ffmpeg's stderr for the life of the process, keeping the tail.

    Nothing used to read this pipe until something had already gone wrong, and
    then it was read with a blocking read-to-EOF on a process that was still
    running — which never returns, and the watchdog made that call holding
    managed_lock. Unread, the pipe also fills after ~64 KB of reconnect
    warnings and ffmpeg blocks writing to it, which looks exactly like a stall.
    """
    try:
        for raw in iter(proc.stderr.readline, b""):
            line = raw.decode("utf-8", errors="replace").rstrip()
            if line:
                tail.append(f"{format_timestamp()} {line}")
    except (ValueError, OSError):
        pass                    # pipe closed under us; the process is gone
    finally:
        try:
            proc.stderr.close()
        except Exception:
            pass


def ffmpeg_stderr_tail(proc):
    """The last lines ffmpeg wrote, oldest first. Never blocks on ffmpeg."""
    tail = getattr(proc, "stderr_tail", None)
    return tail.snapshot() if tail is not None else []


def log_ffmpeg_stderr(stream_name, proc, prefix=""):
    """Print the last few lines ffmpeg wrote, for the terminal."""
    for line in ffmpeg_stderr_tail(proc)[-5:]:
        print(f"[{format_timestamp()}] [{stream_name}] {prefix}ffmpeg: {line}")


FFMPEG_USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")

# Broadcastify premium "Static URL" streams require HTTP basic auth using the
# membership login. Credentials come from the environment so they never land in
# config.json (which is tracked in git).
BROADCASTIFY_AUTH_HOSTS = ("audio.broadcastify.com",)
BROADCASTIFY_USER_ENV = "BROADCASTIFY_USERNAME"
BROADCASTIFY_PASS_ENV = "BROADCASTIFY_PASSWORD"


def url_needs_broadcastify_auth(stream_url):
    try:
        return (urlparse(stream_url).hostname or "").lower() in BROADCASTIFY_AUTH_HOSTS
    except ValueError:
        return False


def broadcastify_auth_header():
    """Build an Authorization header value, or None if credentials are unset."""
    user = os.environ.get(BROADCASTIFY_USER_ENV)
    password = os.environ.get(BROADCASTIFY_PASS_ENV)
    if not user or not password:
        return None
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    return f"Authorization: Basic {token}\r\n"


def start_ffmpeg(stream_url):
    cmd = ["ffmpeg", "-loglevel", "warning",
           "-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_at_eof", "1",
           "-reconnect_delay_max", "30",
           "-user_agent", FFMPEG_USER_AGENT]
    # Sent as a header rather than as userinfo in the URL. Note that basic auth
    # is only base64, so this keeps the plaintext password out of the process
    # list but is not a real secret barrier against anyone who can read `ps`.
    if url_needs_broadcastify_auth(stream_url):
        header = broadcastify_auth_header()
        if header:
            cmd += ["-headers", header]
    cmd += ["-i", stream_url, "-f", "s16le", "-acodec", "pcm_s16le",
            "-ar", str(SAMPLE_RATE), "-ac", "1", "-"]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    proc.stderr_tail = StderrTail()
    threading.Thread(target=_drain_stderr, args=(proc, proc.stderr_tail),
                     daemon=True).start()
    return proc


# Global stream activity tracking (thread-safe)
stream_activity = {}
stream_activity_lock = threading.Lock()


def update_stream_activity(stream_name):
    """Called by reader thread when it receives data."""
    with stream_activity_lock:
        stream_activity[stream_name] = time.monotonic()


def get_stream_activity(stream_name):
    """Get last activity time for a stream."""
    with stream_activity_lock:
        return stream_activity.get(stream_name, 0)


def stream_reader_thread(stream_name, ffmpeg_proc, work_queue, stop_event, debug_vad=False,
                         status=None, queue_health=None):
    """Read PCM from ffmpeg and cut it into transmissions.

    `status` is a dict this thread writes its exit reason into, as
    status["exit"] = (kind, detail). The watchdog notices the thread is gone and
    records that reason, which is the only place it survives — the thread
    itself cannot restart anything.
    """
    if status is None:
        status = {}

    def exited(kind, detail):
        status.setdefault("exit", (kind, detail))

    mini_chunk_samples = int(SAMPLE_RATE * MINI_CHUNK_MS / 1000)
    mini_chunk_bytes = mini_chunk_samples * 2
    silence_split_chunks = int(SILENCE_TO_SPLIT_MS / MINI_CHUNK_MS)
    max_chunks = int(MAX_TRANSMISSION_S * 1000 / MINI_CHUNK_MS)
    min_chunks = int(MIN_TRANSMISSION_S * 1000 / MINI_CHUNK_MS)
    padding_chunks = int(PRE_SPEECH_PADDING_MS / MINI_CHUNK_MS)

    transmission_buf = []
    silence_count = 0
    in_transmission = False
    pre_speech_ring = []
    raw_buffer = b""
    consecutive_timeouts = 0

    try:
        while not stop_event.is_set():
            # Use select to check if data is available before reading
            try:
                # select() on file descriptor with timeout
                ready, _, _ = select.select([ffmpeg_proc.stdout], [], [], READ_TIMEOUT_S)
            except (ValueError, OSError) as e:
                # File descriptor invalid (process died)
                print(f"[{format_timestamp()}] [{stream_name}] SELECT ERROR: {type(e).__name__}: {e}")
                exited("select_error", f"select() failed: {type(e).__name__}: {e}")
                break

            if not ready:
                # Timeout - no data available
                consecutive_timeouts += 1
                if debug_vad:
                    print(f"[{format_timestamp()}] [{stream_name}] READ TIMEOUT ({consecutive_timeouts}/{MAX_CONSECUTIVE_TIMEOUTS})")
                
                # Check if ffmpeg process is still alive
                if ffmpeg_proc.poll() is not None:
                    print(f"[{format_timestamp()}] [{stream_name}] FFmpeg process died (exit code: {ffmpeg_proc.returncode})")
                    log_ffmpeg_stderr(stream_name, ffmpeg_proc, "on death: ")
                    exited("ffmpeg_exit", f"ffmpeg exited with code {ffmpeg_proc.returncode}")
                    break
                
                if consecutive_timeouts >= MAX_CONSECUTIVE_TIMEOUTS:
                    print(f"[{format_timestamp()}] [{stream_name}] STALLED: no data for {MAX_CONSECUTIVE_TIMEOUTS * READ_TIMEOUT_S:.0f}s")
                    exited("stalled", f"ffmpeg running but no audio for "
                                      f"{MAX_CONSECUTIVE_TIMEOUTS * READ_TIMEOUT_S:.0f}s")
                    break
                continue

            # Data is available, reset timeout counter
            consecutive_timeouts = 0

            # os.read returns whatever select saw, where stdout.read(n) blocks
            # until it has all n bytes. An ffmpeg that stalls mid-chunk then
            # left this thread stuck in read(), never reaching the stall
            # check above. raw_buffer below already reassembles partial reads.
            try:
                data = os.read(ffmpeg_proc.stdout.fileno(), mini_chunk_bytes)
            except Exception as e:
                print(f"[{format_timestamp()}] [{stream_name}] READ ERROR: {type(e).__name__}: {e}")
                exited("read_error", f"reading ffmpeg output failed: {type(e).__name__}: {e}")
                break

            if not data:
                print(f"[{format_timestamp()}] [{stream_name}] EOF: stdout closed")
                exited("eof", "ffmpeg closed its output")
                break

            # Update activity tracking
            update_stream_activity(stream_name)
            
            raw_buffer += data
            while len(raw_buffer) >= mini_chunk_bytes:
                chunk_bytes = raw_buffer[:mini_chunk_bytes]
                raw_buffer = raw_buffer[mini_chunk_bytes:]
                try:
                    audio_np = np.frombuffer(chunk_bytes, dtype=np.int16).astype(np.float32) / 32768.0
                except Exception as e:
                    print(f"[{format_timestamp()}] [{stream_name}] AUDIO CONVERSION ERROR: {type(e).__name__}: {e}")
                    continue
                is_speech = has_speech(audio_np, SAMPLE_RATE, debug=debug_vad)

                if is_speech:
                    if not in_transmission:
                        in_transmission = True
                        transmission_buf = list(pre_speech_ring)
                        pre_speech_ring = []
                    transmission_buf.append(audio_np)
                    silence_count = 0
                    if len(transmission_buf) >= max_chunks:
                        _emit_transmission(stream_name, transmission_buf, work_queue, min_chunks,
                                           queue_health)
                        transmission_buf = []
                        in_transmission = False
                else:
                    if in_transmission:
                        silence_count += 1
                        transmission_buf.append(audio_np)
                        if silence_count >= silence_split_chunks:
                            _emit_transmission(stream_name, transmission_buf, work_queue, min_chunks,
                                               queue_health)
                            transmission_buf = []
                            silence_count = 0
                            in_transmission = False
                    else:
                        pre_speech_ring.append(audio_np)
                        if len(pre_speech_ring) > padding_chunks:
                            pre_speech_ring.pop(0)

        if transmission_buf:
            _emit_transmission(stream_name, transmission_buf, work_queue, min_chunks,
                               queue_health)
    except Exception as e:
        print(f"[{format_timestamp()}] [{stream_name}] THREAD ERROR: {type(e).__name__}: {e}")
        exited("thread_error", f"reader crashed: {type(e).__name__}: {e}")
    finally:
        print(f"[{format_timestamp()}] [{stream_name}] THREAD END")
        try:
            work_queue.put((stream_name, None), timeout=5)
        except queue.Full:
            print(f"[{format_timestamp()}] [{stream_name}] QUEUE FULL on shutdown signal")


def _emit_transmission(stream_name, mini_chunks, work_queue, min_chunks, health=None):
    if len(mini_chunks) < min_chunks:
        return
    try:
        audio = np.concatenate(mini_chunks)
        pcm_bytes = (audio * 32768).astype(np.int16).tobytes()
        work_queue.put((stream_name, pcm_bytes), timeout=5)
    except queue.Full:
        print(f"[{format_timestamp()}] [{stream_name}] QUEUE FULL: dropping transmission")
        if health is not None:
            health.failed("queue_full",
                          f"transcription queue full ({work_queue.maxsize}); "
                          f"dropped a {len(mini_chunks) * MINI_CHUNK_MS / 1000:.1f}s "
                          f"transmission")
        return
    except Exception as e:
        print(f"[{format_timestamp()}] [{stream_name}] EMIT ERROR: {type(e).__name__}: {e}")
        if health is not None:
            health.failed("emit_error", f"{type(e).__name__}: {e}")
        return
    if health is not None:
        health.ok()


# ===================================================================
# Whisper binary / model finders
# ===================================================================
def find_whisper_bin():
    for c in ["./whisper.cpp/build/bin/whisper-cli",
              str(Path.home() / "whisper.cpp/build/bin/whisper-cli")]:
        if Path(c).exists():
            return c
    result = subprocess.run(["which", "whisper-cli"], capture_output=True, text=True)
    if result.returncode == 0:
        return result.stdout.strip()
    return None


def find_model_file(model_name):
    for c in [f"./whisper.cpp/models/ggml-{model_name}.bin",
              str(Path.home() / f"whisper.cpp/models/ggml-{model_name}.bin")]:
        if Path(c).exists():
            return c
    return None


def format_timestamp():
    """Wall-clock time for terminal output. Events carry UTC — see events.py."""
    return events.local_clock()


# ===================================================================
# Config loader
# ===================================================================
ENV_VAR_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def expand_env_vars(value, missing):
    """Recursively substitute ${VAR} references in config strings.

    Unset variables expand to an empty string and are collected in `missing`
    so the caller can warn about them.
    """
    if isinstance(value, str):
        def replace(match):
            name = match.group(1)
            env_value = os.environ.get(name)
            if env_value is None:
                missing.add(name)
                return ""
            return env_value
        return ENV_VAR_PATTERN.sub(replace, value)
    if isinstance(value, dict):
        return {k: expand_env_vars(v, missing) for k, v in value.items()}
    if isinstance(value, list):
        return [expand_env_vars(v, missing) for v in value]
    return value


def load_config(config_path):
    """Load and validate the JSON config file.

    String values may reference environment variables as ${VAR}; secrets such
    as feed tokens and webhook URLs should be kept out of the file this way.

    Returns a dict with:
        whisper: {bin, model, model_path}
        store: {path, retention_days, enabled}
        groups: {group_name: {outputs: GroupOutputs, streams: [...], pollers: [...]}}
        all_streams: [{name, url, jargon_prompt, tone_lookup_path, group}]
    """
    with open(config_path) as f:
        raw = json.load(f)

    missing = set()
    raw = expand_env_vars(raw, missing)
    for name in sorted(missing):
        print(f"[config] Warning: ${{{name}}} is not set, expanded to empty string")

    whisper_cfg = raw.get("whisper", {})

    store_cfg = raw.get("store", {})
    store_cfg = {
        "path": store_cfg.get("path", DEFAULT_DB_PATH),
        "retention_days": store_cfg.get("retention_days", DEFAULT_RETENTION_DAYS),
        "enabled": store_cfg.get("enabled", True),
    }

    audio_cfg = raw.get("audio", {})
    audio_cfg = {
        "enabled": audio_cfg.get("enabled", True),
        "dir": audio_cfg.get("dir", clips.DEFAULT_DIR),
        "retention_days": audio_cfg.get("retention_days", clips.DEFAULT_RETENTION_DAYS),
        "bitrate": audio_cfg.get("bitrate", clips.DEFAULT_BITRATE),
    }

    groups = {}
    all_streams = []
    color_idx = 0

    for group_name, group_def in raw.get("groups", {}).items():
        # Outputs
        out_cfg = group_def.get("outputs", {})
        outputs = GroupOutputs(
            discord_webhook=out_cfg.get("discord_webhook"),
            feed_url=out_cfg.get("feed_url"),
            feed_token=out_cfg.get("feed_token"),
        )

        # Streams
        streams = []
        for s in group_def.get("streams", []):
            entry = {
                "name": s.get("name", f"Stream {color_idx + 1}"),
                "url": s["url"],
                "jargon_prompt": load_jargon(s.get("jargon")),
                "tone_lookup_path": s.get("tone_lookup"),
                "group": group_name,
                "color": STREAM_COLORS[color_idx % len(STREAM_COLORS)],
                "silence_alert_minutes": s.get("silence_alert_minutes",
                                               DEFAULT_SILENCE_ALERT_MIN),
            }
            streams.append(entry)
            all_streams.append(entry)
            color_idx += 1

        # Pollers
        pollers = group_def.get("pollers", [])

        groups[group_name] = {
            "outputs": outputs,
            "streams": streams,
            "pollers": pollers,
        }

    return {
        "whisper": whisper_cfg,
        "store": store_cfg,
        "audio": audio_cfg,
        "shift_change": shift_change.parse_config(raw.get("shift_change")),
        "incident_summary": incident_summary.parse_config(raw.get("incident_summary")),
        "groups": groups,
        "all_streams": all_streams,
    }


# ===================================================================
# Cutover seeding
# ===================================================================
def seed_state(groups, store, waf_tokens=None):
    """Populate an empty store from one poll of each source, announcing nothing.

    Only needed once, at cutover. The pollers no longer suppress their first
    poll — that suppression is what used to lose incidents that appeared during
    downtime — so starting against an empty database would treat everything
    currently active as new and announce all of it. Seeding first avoids that
    one-off flood. Running it against an already-populated store is harmless.
    """
    if store is None:
        print("[seed] No state store configured; nothing to seed")
        return

    for group_name, group in groups.items():
        for poller_cfg in group["pollers"]:
            ptype = poller_cfg["type"]
            scope = f"{group_name}:{ptype}"
            try:
                if ptype == "pulsepoint":
                    from pulsepoint_poller import IncidentTracker, fetch_incidents
                    result = fetch_incidents(
                        poller_cfg["agency"],
                        token=waf_tokens.get() if waf_tokens else None)
                    if not result.ok:
                        print(f"[seed] [{group_name}] pulsepoint: "
                              f"{result.error}")
                        continue
                    tracker = IncidentTracker(
                        unit_prefixes=poller_cfg.get("unit_prefix"), store=store,
                        scope=scope, agency=poller_cfg["agency"])
                    count = len(tracker.update(result.active))

                elif ptype == "nanaimo_fire":
                    from nanaimo_fire_poller import NanaimoFireTracker, fetch_incidents
                    features = fetch_incidents()
                    if features is None:
                        print(f"[seed] [{group_name}] nanaimo_fire: no data returned")
                        continue
                    count = len(NanaimoFireTracker(store=store, scope=scope)
                                .update(features))

                elif ptype == "bc_wildfire":
                    from bc_wildfire_poller import (BCWildfireTracker,
                                                    fetch_incidents, parse_polygon)
                    polygon_cfg = poller_cfg.get("polygon")
                    polygon = parse_polygon(polygon_cfg) if polygon_cfg else None
                    incidents = fetch_incidents(poller_cfg.get("fire_centre_code"))
                    if incidents is None:
                        print(f"[seed] [{group_name}] bc_wildfire: no data returned")
                        continue
                    count = len(BCWildfireTracker(polygon=polygon, store=store,
                                                  scope=scope).update(incidents))
                else:
                    print(f"[seed] [{group_name}] Unknown poller type: {ptype}")
                    continue

                print(f"[seed] [{group_name}] {ptype}: absorbed {count} record(s)")
            except Exception as e:
                print(f"[seed] [{group_name}] {ptype} failed: {e}", file=sys.stderr)

    print("[seed] Done. Start normally — only genuinely new activity is reported.")


# ===================================================================
# Main
# ===================================================================
def poller_scope(group_name, poller_cfg):
    """A stable identity for one watcher, isolating its rows from every other.

    Two watchers that share a scope read each other's rows as missing from their
    own snapshot and flap between cleared and re-declared on every poll, forever.
    What makes them different is their upstream filter, so the filter has to be
    part of the scope: the shipped config polls PulsePoint agency EMS1201 twice
    with different unit prefixes, and runs bc_wildfire against two fire centres.

    Group and type alone would be enough for that config — both pairs happen to
    sit in different groups — but only by luck, and the failure is silent.

    The value is also a durable key, so it deliberately excludes anything that
    is not part of the watcher's identity. Changing a filter does change it, and
    that is correct: a different filter is a different view, and it should start
    from its own state rather than inherit rows it never saw.
    """
    ptype = poller_cfg["type"]
    parts = [group_name, ptype]
    if ptype == "pulsepoint":
        parts.append(str(poller_cfg.get("agency", "")))
        prefixes = poller_cfg.get("unit_prefix") or []
        parts.append("+".join(str(p) for p in prefixes))
    elif ptype == "bc_wildfire":
        parts.append(str(poller_cfg.get("fire_centre_code") or "all"))
    return ":".join(parts)


def check_scopes(groups):
    """Refuse to start two watchers that would share a scope."""
    seen = {}
    for group_name, g in groups.items():
        for poller_cfg in g["pollers"]:
            scope = poller_scope(group_name, poller_cfg)
            if scope in seen:
                print(f"[error] Two pollers resolve to the same state scope "
                      f"{scope!r}. They would read each other's incidents as "
                      f"cleared and re-announce them on every poll. Give them "
                      f"different filters or put them in different groups.")
                sys.exit(1)
            seen[scope] = True


def should_delete_clip(text, clip):
    """Whether a clip should be removed after transcription.

    `text` is what transcribe_chunk returned: a transcript, "" for nothing
    transcribable, or None when whisper itself failed.

    A clip is deleted only when this transmission created it and produced
    nothing worth keeping. whisper failing is not that case — it is the case
    the clip exists for.
    """
    if clip is None:
        return False
    if text:
        return False            # emitted, with the clip attached
    if text is None:
        return False            # whisper crashed or timed out — keep the audio
    # On a dedup hit an earlier transcript still references this clip.
    return not clip.get("reused")


def main():
    parser = argparse.ArgumentParser(
        description="Live-transcribe scanner audio streams using whisper.cpp")
    parser.add_argument("stream_url", nargs="?", default=None,
                        help="Audio stream URL (quick single-stream mode)")
    parser.add_argument("--config", "-c",
                        help="Path to config.json (recommended)")
    parser.add_argument("--jargon", "-j", help="Jargon file (single-stream mode)")
    parser.add_argument("--model", "-m", default="large-v3")
    parser.add_argument("--model-path", "-M")
    parser.add_argument("--whisper-bin", "-w")
    parser.add_argument("--whisper-server", metavar="BIN",
                        help="Keep the model loaded in this whisper-server "
                             "instead of loading it per transmission (also "
                             "whisper.server.bin in config.json). It must be "
                             "built with patches/whisper-server-reset-state.patch.")
    parser.add_argument("--no-tones", action="store_true")
    parser.add_argument("--no-color", action="store_true")
    parser.add_argument("--debug-vad", action="store_true")
    parser.add_argument("--no-store", action="store_true",
                        help="Disable durable state. Change detection falls back "
                             "to memory, so a restart re-announces everything.")
    parser.add_argument("--no-audio", action="store_true",
                        help="Do not keep audio clips for transcripts.")
    parser.add_argument("--seed", action="store_true",
                        help="Populate the state store from one poll of each "
                             "source and exit, announcing nothing. Run this once "
                             "at cutover so the first real start does not report "
                             "every currently-active incident as new.")
    # Legacy single-output flags (used in single-stream mode)
    parser.add_argument("--discord-webhook")
    parser.add_argument("--feed-url")
    parser.add_argument("--feed-token")
    args = parser.parse_args()

    if not args.stream_url and not args.config:
        parser.error("Provide a stream URL or --config config.json")

    # --- Load config ---
    if args.config:
        config = load_config(args.config)
    else:
        # Build a config from CLI args for backwards compatibility
        config = {
            "whisper": {"bin": args.whisper_bin, "model": args.model, "model_path": args.model_path},
            "groups": {
                "default": {
                    "outputs": GroupOutputs(
                        discord_webhook=args.discord_webhook,
                        feed_url=args.feed_url,
                        feed_token=args.feed_token,
                    ),
                    "streams": [{
                        "name": "Scanner",
                        "url": args.stream_url,
                        "jargon_prompt": load_jargon(args.jargon),
                        "tone_lookup_path": None,
                        "group": "default",
                        "color": STREAM_COLORS[0],
                    }],
                    "pollers": [],
                }
            },
            "store": {"path": DEFAULT_DB_PATH,
                      "retention_days": DEFAULT_RETENTION_DAYS,
                      "enabled": True},
            "audio": {"enabled": True,
                      "dir": clips.DEFAULT_DIR,
                      "retention_days": clips.DEFAULT_RETENTION_DAYS,
                      "bitrate": clips.DEFAULT_BITRATE},
            "all_streams": [{
                "name": "Scanner",
                "url": args.stream_url,
                "jargon_prompt": load_jargon(args.jargon),
                "tone_lookup_path": None,
                "group": "default",
                "color": STREAM_COLORS[0],
            }],
        }

    all_streams = config["all_streams"]
    groups = config["groups"]

    # --- State store ---
    # Shared by every poller for change detection. Without it each poller falls
    # back to in-memory state, which is what made restarts either replay every
    # active incident or silently swallow whatever happened during downtime.
    store_cfg = config["store"]
    store = None
    if store_cfg["enabled"] and not args.no_store:
        check_scopes(groups)
        try:
            store = Store(store_cfg["path"],
                          retention_days=store_cfg["retention_days"])
            swept, events_swept, unconsumed = store.sweep()
            detail = []
            if swept:
                detail.append(f"swept {swept} row(s)")
            if events_swept:
                detail.append(f"{events_swept} event(s)")
            print(f"[init] State store: {store_cfg['path']} "
                  f"(retention {store_cfg['retention_days']}d"
                  + (", " + ", ".join(detail) if detail else "") + ")")
            if unconsumed:
                print(f"[warn] Retention dropped {unconsumed} event(s) that an "
                      f"output had not consumed — check output cursors "
                      f"({store.events.cursors()})")
        except Exception as e:
            print(f"[warn] State store unavailable ({e}); "
                  f"falling back to in-memory change detection")
            store = None
    else:
        print("[init] State store: disabled (in-memory change detection)")

    # --- Audio clips ---
    # A transcript of garbled radio is not verifiable without the audio it came
    # from, and whisper hallucinates. Clips need the store for their index, so
    # --no-store disables them too.
    #
    # Every branch reports itself. An operator running --no-store --no-audio has
    # to learn both facts, not whichever one happens to be tested first.
    audio_cfg = config["audio"]
    clip_store = None
    audio_wanted = audio_cfg["enabled"] and not args.no_audio
    if not audio_wanted:
        print("[init] Audio clips: disabled")
    elif store is None:
        print("[init] Audio clips: disabled (the clip index lives in the "
              "state store)")
    else:
        ok, detail = clips.probe_encoder()
        if not ok:
            # Falling back to WAV would be ~16x the bytes for the same week of
            # retention, so this stays off rather than quietly filling the disk.
            print(f"[warn] Audio clips disabled: {detail}. Install ffmpeg with "
                  f"libopus, or set audio.enabled=false to silence this.")
        else:
            try:
                clip_store = clips.ClipStore(
                    store,
                    directory=audio_cfg["dir"],
                    retention_days=audio_cfg["retention_days"],
                    bitrate=audio_cfg["bitrate"],
                    sample_rate=SAMPLE_RATE)
                expired, orphans = clip_store.sweep()
                count, total_bytes = clip_store.usage()
                swept = []
                if expired:
                    swept.append(f"{expired} expired")
                if orphans:
                    swept.append(f"{orphans} orphaned")
                print(f"[init] Audio clips: {audio_cfg['dir']} "
                      f"({audio_cfg['bitrate']} opus, retention "
                      f"{audio_cfg['retention_days']}d, {count} held, "
                      f"{total_bytes / 1e6:.1f} MB"
                      + (", swept " + " and ".join(swept) if swept else "") + ")")
            except Exception as e:
                print(f"[warn] Audio clips unavailable ({type(e).__name__}: {e})")
                clip_store = None

    # Groups are built before the store exists, so hand each one the log now,
    # and stand up a delivery worker per configured destination. Without a store
    # there is nowhere to queue, so emit() falls back to blocking inline sends —
    # degraded, but the scanner still runs, which is the point of --no-store.
    stop_event = threading.Event()
    output_manager = None
    if store is not None:
        output_manager = outputs.OutputManager(store.events, stop_event)
        for group_name, g in groups.items():
            out = g["outputs"]
            out.event_log = store.events
            out.manager = output_manager
            output_manager.add_group(group_name,
                                     discord_webhook=out.discord_webhook,
                                     feed_url=out.feed_url,
                                     feed_token=out.feed_token)

    # One TokenCache for the whole process. The shipped config runs two
    # PulsePoint pollers against the same agency with different unit filters;
    # the token is not per-request, so they share one rather than each
    # launching a browser every few minutes.
    waf_tokens = None
    if any(p["type"] == "pulsepoint"
           for g in groups.values() for p in g["pollers"]):
        import waf_token
        waf_tokens = waf_token.TokenCache(store=store)

    if args.seed:
        seed_state(groups, store, waf_tokens=waf_tokens)
        return

    if not all_streams:
        print("[error] No streams configured")
        sys.exit(1)

    # Broadcastify premium streams fail with 401 if credentials are missing;
    # say so up front rather than looping on connection failures.
    if any(url_needs_broadcastify_auth(s["url"]) for s in all_streams):
        if broadcastify_auth_header():
            print("[init] Broadcastify credentials: loaded from environment")
        else:
            print(f"[error] Broadcastify streams are configured but "
                  f"${BROADCASTIFY_USER_ENV}/${BROADCASTIFY_PASS_ENV} are not set.")
            sys.exit(1)

    # --- Locate whisper.cpp ---
    w_cfg = config["whisper"]
    whisper_bin = args.whisper_bin or w_cfg.get("bin") or find_whisper_bin()
    if not whisper_bin:
        print("[error] Could not find whisper-cli binary.")
        sys.exit(1)
    print(f"[init] whisper-cli: {whisper_bin}")

    model_name = args.model or w_cfg.get("model", "large-v3")
    if args.model_path or w_cfg.get("model_path"):
        model_path = args.model_path or w_cfg["model_path"]
    else:
        model_path = find_model_file(model_name)
    if not model_path or not Path(model_path).exists():
        print(f"[error] Model file not found for '{model_name}'.")
        sys.exit(1)
    print(f"[init] Model: {model_path}")

    # --- whisper-server (optional) ---
    # `"server": {"bin": "...", "port": 8178, "threads": 4}`. There is no
    # default bin: a stock whisper-server reuses one decoder state across
    # requests, so the same audio transcribes differently depending on what
    # came before it (0/12 clips stable over 4 rounds on our traffic, against
    # 12/12 for whisper-cli). It runs, and looks fine, so it has to be chosen
    # on purpose: build it with patches/whisper-server-reset-state.patch.
    server_cfg = dict(w_cfg.get("server") or {})
    if args.whisper_server:
        server_cfg["bin"] = args.whisper_server
    whisper_server = None
    if server_cfg:
        server_bin = server_cfg.get("bin")
        if not server_bin:
            print("[warn] whisper.server has no bin; using whisper-cli "
                  "(see patches/whisper-server-reset-state.patch)")
        elif not Path(server_bin).exists():
            print(f"[warn] whisper-server not found at {server_bin}; using whisper-cli")
        else:
            whisper_server = WhisperServer(
                server_bin, whisper_bin, model_path,
                port=server_cfg.get("port", WHISPER_SERVER_PORT),
                threads=server_cfg.get("threads", 4))
            whisper_server.start()
            t0 = time.monotonic()
            if whisper_server.wait_ready():
                print(f"[init] whisper-server: {whisper_server.base_url} "
                      f"(model loaded in {time.monotonic() - t0:.1f}s)")
            else:
                tail = " | ".join(whisper_server.stderr_tail.snapshot()[-3:])
                print(f"[warn] whisper-server not ready; using whisper-cli "
                      f"until it is ({tail})")

    # --- Build lookups ---
    stream_group_map = {}   # stream_name -> group_name
    stream_jargon = {}      # stream_name -> prompt or None
    stream_color_map = {}   # stream_name -> ANSI color

    for s in all_streams:
        stream_group_map[s["name"]] = s["group"]
        stream_jargon[s["name"]] = s["jargon_prompt"]
        stream_color_map[s["name"]] = s["color"] if not args.no_color else ""

    # Print stream info
    for group_name, g in groups.items():
        print(f"\n[init] === Group: {group_name} ===")
        out = g["outputs"]
        if out.discord_webhook:
            print(f"[init]   Discord: configured")
        if out.feed_url:
            print(f"[init]   Web feed: {out.feed_url}")
        for s in g["streams"]:
            color = s["color"] if not args.no_color else ""
            reset = COLOR_RESET if not args.no_color else ""
            j = "with jargon" if s["jargon_prompt"] else "no jargon"
            print(f"[init]   {color}{s['name']}{reset}: {s['url']} ({j})")
        for p in g["pollers"]:
            print(f"[init]   Poller: {p['type']}"
                  + (f" (agency: {p.get('agency', '?')})" if p.get('agency') else ""))

    # --- Tone detector (per-stream) ---
    stream_tone_detectors = {}
    if not args.no_tones:
        try:
            from tone_detector import TwoToneDetector
            for s in all_streams:
                tlp = s.get("tone_lookup_path")
                if tlp:
                    safe_name = s["name"].lower().replace(" ", "_")
                    unknown_log = f"unknown_tones_{safe_name}.log"
                    det = TwoToneDetector(lookup_path=tlp, unknown_log_path=unknown_log)
                    stream_tone_detectors[s["name"]] = det
                    print(f"[init]   {s['name']}: tone detector ready ({len(det.lookup)} mappings)")
            if stream_tone_detectors:
                print(f"[init] Tone detection enabled for {len(stream_tone_detectors)} stream(s)")
            else:
                print("[init] Tone detection disabled (no streams have tone_lookup configured)")

        except ImportError:
            print("\n[init] Tone detection disabled (tone_detector.py not found)")

    HALLUCINATIONS.update(load_hallucinations())
    print(f"[init] Loaded {len(HALLUCINATIONS)} hallucination filters")

    # --- VAD ---
    print(f"[init] Chunking: transmission-aware (flux: {SPECTRAL_FLUX_THRESHOLD}, "
          f"split: {SILENCE_TO_SPLIT_MS}ms)")
    print(f"[init] Read timeout: {READ_TIMEOUT_S}s, max consecutive: {MAX_CONSECUTIVE_TIMEOUTS}")

    # --- Start pollers per group ---
    all_pollers = []

    for group_name, g in groups.items():
        out = g["outputs"]
        for poller_cfg in g["pollers"]:
            ptype = poller_cfg["type"]

            if ptype == "pulsepoint":
                try:
                    from pulsepoint_poller import PulsePointPoller, format_event, format_event_discord
                    agency = poller_cfg["agency"]
                    prefixes = poller_cfg.get("unit_prefix")

                    def make_pp_cb(o, gn):
                        def cb(event):
                            msg = format_event(event)
                            print(f"[{format_timestamp()}] [{gn}] {msg}")
                            o.emit(events.poller(gn, event, msg,
                                                 format_event_discord(event)))
                        return cb

                    pp = PulsePointPoller(agency_id=agency, unit_prefixes=prefixes,
                                          callback=make_pp_cb(out, group_name),
                                          store=store,
                                          scope=poller_scope(group_name, poller_cfg),
                                          group=group_name,
                                          tokens=waf_tokens)
                    pp.start()
                    all_pollers.append(pp)
                    print(f"[init] [{group_name}] PulsePoint poller started (agency: {agency})")
                except ImportError:
                    print(f"[warn] [{group_name}] PulsePoint disabled (missing dependency)")

            elif ptype == "nanaimo_fire":
                try:
                    from nanaimo_fire_poller import NanaimoFirePoller, \
                        format_event as nf_fmt, format_event_discord as nf_fmt_d

                    def make_nf_cb(o, gn):
                        def cb(event):
                            print(f"[{format_timestamp()}] [{gn}] {nf_fmt(event)}")
                            o.emit(events.poller(gn, event, nf_fmt(event),
                                                 nf_fmt_d(event)))
                        return cb

                    nf = NanaimoFirePoller(callback=make_nf_cb(out, group_name),
                                           store=store,
                                           scope=poller_scope(group_name, poller_cfg))
                    nf.start()
                    all_pollers.append(nf)
                    print(f"[init] [{group_name}] Nanaimo Fire poller started")
                except ImportError:
                    print(f"[warn] [{group_name}] Nanaimo Fire disabled (missing module)")

            elif ptype == "bc_wildfire":
                try:
                    from bc_wildfire_poller import BCWildfirePoller, parse_polygon, \
                        format_event as wf_fmt, format_event_discord as wf_fmt_d

                    polygon_cfg = poller_cfg.get("polygon")
                    polygon = parse_polygon(polygon_cfg) if polygon_cfg else None
                    fire_centre = poller_cfg.get("fire_centre_code")

                    def make_wf_cb(o, gn):
                        def cb(event):
                            print(f"[{format_timestamp()}] [{gn}] {wf_fmt(event)}")
                            # Everything is recorded, including wildfire_removed.
                            # It was never announced and still is not — the
                            # suppression moved into outputs.SUPPRESSED_TYPES, so
                            # the log stays a complete record of what was seen.
                            o.emit(events.poller(gn, event, wf_fmt(event),
                                                 wf_fmt_d(event)))

                        return cb

                    wf = BCWildfirePoller(polygon=polygon,
                                          fire_centre_code=fire_centre,
                                          callback=make_wf_cb(out, group_name),
                                          store=store,
                                          scope=poller_scope(group_name, poller_cfg))
                    wf.start()
                    all_pollers.append(wf)
                    scope = f"{len(polygon)} point polygon" if polygon else "no polygon filter"
                    print(f"[init] [{group_name}] BC Wildfire poller started ({scope})")
                except ImportError:
                    print(f"[warn] [{group_name}] BC Wildfire disabled (missing module)")

            else:
                print(f"[warn] [{group_name}] Unknown poller type: {ptype}")

    # --- Stream manager ---
    work_queue = queue.Queue(maxsize=20)

    # Delivery workers. Started after the pollers so anything they emitted
    # during startup is already in the log and goes out in the first pass.
    if output_manager is not None:
        output_manager.start()
        if output_manager.workers:
            names = ", ".join(w.cursor_name for w in output_manager.workers)
            print(f"[init] Output workers: {names}")
        else:
            print("[init] Output workers: none configured")

    # --- Shift change ---
    # Summaries are appended to the log like any other event, so they need the
    # store, and they are Discord-only, so only streams in a group with a
    # webhook get one.
    shift_cfg = config.get("shift_change")
    if shift_cfg is not None:
        targets = [(group_name, s["name"], g["outputs"].emit)
                   for group_name, g in groups.items()
                   if g["outputs"].discord_webhook
                   for s in g["streams"]]
        if store is None:
            print("[init] Shift change: disabled (needs the state store)")
        elif not targets:
            print("[init] Shift change: disabled (no group has a Discord webhook)")
        else:
            summarizer = shift_change.make_summarizer(shift_cfg)
            if summarizer is None:
                print("[warn] Shift change: no OpenAI API key "
                      "(shift_change.openai.api_key) and no local base_url; "
                      "summaries will be the automatic fallback only")
            shift_change.ShiftScheduler(
                store.events, store.kv, targets, shift_cfg, summarizer, stop_event,
                health=events.PollerHealth("shift_change", target="llm",
                                           emit=store.events.append),
            ).start()
            times = ", ".join(f"{h:02d}:{m:02d}" for h, m in shift_cfg["times"])
            print(f"[init] Shift change: {times} {shift_cfg['timezone']}, "
                  f"{len(targets)} stream(s)"
                  + (f", {shift_change.describe(summarizer)}" if summarizer else ""))

    # --- Incident summaries ---
    # Same shape as Shift Change: appended to the log, Discord-only. No local
    # fallback — see incident_summary.py.
    incident_cfg = config.get("incident_summary")
    if incident_cfg is not None:
        targets = incident_summary.targets_for(groups)
        summarizer = incident_summary.make_summarizer(incident_cfg)
        if store is None:
            print("[init] Incident summaries: disabled (needs the state store)")
        elif not targets:
            print("[init] Incident summaries: disabled (no group with PulsePoint "
                  "has a Discord webhook)")
        elif summarizer is None:
            print("[warn] Incident summaries: disabled (no API key in "
                  "incident_summary.openai.api_key)")
        else:
            incident_summary.IncidentSummaryWorker(
                store.events, store.kv, targets, incident_cfg, summarizer, stop_event,
                health=events.PollerHealth("incident_summary", target="llm",
                                           emit=store.events.append),
            ).start()
            print(f"[init] Incident summaries: {', '.join(targets)}, "
                  f"{shift_change.describe(summarizer)}")

    # --- Tone lookup reloader (per-stream) ---
    if stream_tone_detectors:
        from tone_detector import load_lookup_table

        def lookup_reloader():
            while not stop_event.is_set():
                stop_event.wait(300)
                if stop_event.is_set():
                    break
                for sname, det in stream_tone_detectors.items():
                    try:
                        new_lookup = load_lookup_table(det.lookup_path)
                        det.lookup = new_lookup
                        print(f"[{format_timestamp()}] [tones] [{sname}] Reloaded lookup ({len(new_lookup)} mappings)")
                    except Exception as e:
                        print(f"[{format_timestamp()}] [tones] [{sname}] Lookup reload failed: {e}")

        threading.Thread(target=lookup_reloader, daemon=True).start()

    def hallucinations_reloader():
        while not stop_event.is_set():
            stop_event.wait(300)
            if stop_event.is_set():
                break
            try:
                new_hallucinations = load_hallucinations()
                HALLUCINATIONS.clear()
                HALLUCINATIONS.update(new_hallucinations)
                print(f"[{format_timestamp()}] [hallucinations] Reloaded ({len(new_hallucinations)} filters)")
            except Exception as e:
                print(f"[{format_timestamp()}] [hallucinations] Reload failed: {e}")

    threading.Thread(target=hallucinations_reloader, daemon=True).start()

    # --- Retention ---
    # Both sweeps used to run only at startup, which is close to never: the
    # scanner is built to stay up for months, restarting ffmpeg subprocesses
    # rather than the process. On a box that never restarts, no expires_at was
    # ever evaluated and no orphan ever collected, so clips grew without bound
    # at roughly 2 kB per second of speech per stream — against a README that
    # sizes a disk for seven days.
    MAINTENANCE_INTERVAL_S = 3600

    def maintenance_loop():
        while not stop_event.is_set():
            stop_event.wait(MAINTENANCE_INTERVAL_S)
            if stop_event.is_set():
                break
            if store is not None:
                try:
                    rows, events_removed, unconsumed = store.sweep()
                    if rows or events_removed:
                        print(f"[{format_timestamp()}] [retention] swept "
                              f"{rows} row(s), {events_removed} event(s)")
                    if unconsumed:
                        print(f"[warn] [retention] dropped {unconsumed} event(s) "
                              f"an output had not consumed "
                              f"({store.events.cursors()})")
                except Exception as e:
                    print(f"[warn] [retention] store sweep failed "
                          f"({type(e).__name__}: {e})")
            if clip_store is not None:
                try:
                    expired, orphans = clip_store.sweep()
                    if expired or orphans:
                        count, total_bytes = clip_store.usage()
                        print(f"[{format_timestamp()}] [retention] clips: "
                              f"{expired} expired, {orphans} orphaned, "
                              f"{count} held ({total_bytes / 1e6:.1f} MB)")
                except Exception as e:
                    print(f"[warn] [retention] clip sweep failed "
                          f"({type(e).__name__}: {e})")

    if store is not None or clip_store is not None:
        threading.Thread(target=maintenance_loop, daemon=True).start()

    # --- Stream health ---
    # Everything that can stop a feed transcribing while the stream itself is
    # fine online — ffmpeg dying or stalling, the watchdog restarting it, the
    # transcription queue overflowing, whisper failing — is recorded to the
    # event log here, not just printed. Read it back with
    # `python store.py --health` (or `--health --history`).
    stream_health = {}
    for s in all_streams:
        emit = groups[s["group"]]["outputs"].emit
        stream_health[s["name"]] = {
            component: events.StreamHealth(s["name"], component,
                                           group=s["group"], emit=emit)
            for component in events.STREAM_COMPONENTS
        }

    managed_streams = []
    managed_lock = threading.Lock()

    def start_one_stream(stream_def):
        proc = start_ffmpeg(stream_def["url"])
        status = {}
        reader = threading.Thread(
            target=stream_reader_thread,
            args=(stream_def["name"], proc, work_queue, stop_event, args.debug_vad,
                  status, stream_health[stream_def["name"]]["queue"]),
            daemon=True)
        reader.start()
        return {
            "name": stream_def["name"],
            "url": stream_def["url"],
            "proc": proc,
            "reader": reader,
            "status": status,
            "started_at": time.monotonic(),
            "startup_verified": False,  # New field for startup verification
        }

    for s in all_streams:
        color = s["color"] if not args.no_color else ""
        reset = COLOR_RESET if not args.no_color else ""
        print(f"[stream] Connecting to {color}{s['name']}{reset}...")
        managed_streams.append(start_one_stream(s))

    time.sleep(3)
    for ms in managed_streams:
        if ms["proc"].poll() is not None:
            print(f"[error] {ms['name']} failed to connect")
            log_ffmpeg_stderr(ms['name'], ms["proc"], "startup: ")

    active = sum(1 for ms in managed_streams if ms["proc"].poll() is None)
    print(f"\n[stream] {active}/{len(all_streams)} streams connected.")
    print(f"[stream] Streams restart every {STREAM_RESTART_S // 3600}h")
    print(f"[stream] Startup grace period: {STARTUP_GRACE_PERIOD_S}s")
    print("=" * 60)

    def kill_ffmpeg(proc):
        """Aggressively kill an FFmpeg process and close its pipes.

        stderr is left to its drain thread, which closes it at EOF. Closing it
        here would contend with that thread's readline for the buffer lock.

        stdout is closed only once ffmpeg is dead, for the same reason. On
        2026-11-29 a Kelowna ffmpeg ignored SIGTERM while its reader sat inside
        stdout.read(); close() waited on the buffer lock that read held, so the
        watchdog blocked here holding managed_lock. No stream was restarted for
        hours after that, and SIGTERM to the scanner hung too. Once ffmpeg is
        dead, the reader's read() sees EOF and lets go of the lock.
        """
        try:
            proc.terminate()
        except Exception:
            pass
        try:
            proc.wait(timeout=3)
        except Exception:
            try:
                proc.kill()  # SIGKILL if it didn't die from SIGTERM
                proc.wait(timeout=2)
            except Exception:
                pass
        try:
            proc.stdout.close()
        except Exception:
            pass

    def record_restart(ms, kind, detail):
        """Record why a stream is being restarted, with ffmpeg's last words."""
        now = time.monotonic()
        last = get_stream_activity(ms["name"])
        event = stream_health[ms["name"]]["audio"].failed(kind, detail, context={
            "stderr": ffmpeg_stderr_tail(ms["proc"]),
            "exit_code": ms["proc"].poll(),
            "uptime_s": round(now - ms["started_at"], 1),
            "last_audio_s_ago": round(now - last, 1) if last else None,
        })
        if event is not None:
            print(f"[{format_timestamp()}] [health] {event['render']['plain']}")

    def check_stream(i, ms, now):
        """One stream's watchdog pass. Returns the entry to keep in its slot."""
        # Check if thread died
        if not ms["reader"].is_alive():
            kind, detail = ms["status"].get(
                "exit", ("reader_died", "reader thread ended without a reason"))
            print(f"[{format_timestamp()}] [stream] {ms['name']} reader thread died "
                  f"({detail}), restarting...")
            log_ffmpeg_stderr(ms['name'], ms["proc"], "before restart: ")
            record_restart(ms, kind, detail)
            kill_ffmpeg(ms["proc"])
            return start_one_stream(all_streams[i])

        age = now - ms["started_at"]

        # Check if ffmpeg process died
        if ms["proc"].poll() is not None:
            print(f"[{format_timestamp()}] [stream] {ms['name']} ffmpeg died (exit: {ms['proc'].returncode}), restarting...")
            log_ffmpeg_stderr(ms['name'], ms["proc"])
            record_restart(ms, "ffmpeg_exit",
                           f"ffmpeg exited with code {ms['proc'].returncode}")
            kill_ffmpeg(ms["proc"])
            return start_one_stream(all_streams[i])

        # Check for startup verification (stream must produce data within grace period)
        if not ms["startup_verified"]:
            last_activity = get_stream_activity(ms["name"])
            time_since_start = now - ms["started_at"]
            time_since_data = now - last_activity

            if time_since_start > STARTUP_GRACE_PERIOD_S and time_since_data > STARTUP_GRACE_PERIOD_S:
                print(f"[{format_timestamp()}] [stream] {ms['name']} STARTUP FAILED: no data after {time_since_start:.0f}s")
                log_ffmpeg_stderr(ms['name'], ms["proc"], "startup failed: ")
                record_restart(ms, "startup_failed",
                               f"no audio within {time_since_start:.0f}s of connecting")
                kill_ffmpeg(ms["proc"])
                return start_one_stream(all_streams[i])
            elif time_since_data < STARTUP_GRACE_PERIOD_S:
                # Stream has produced data recently, mark as verified
                ms["startup_verified"] = True
                recovered = stream_health[ms["name"]]["audio"].ok()
                if recovered is not None:
                    print(f"[{format_timestamp()}] [health] {recovered['render']['plain']}")

        # Steady-state liveness check: restart if no data for too long
        if ms["startup_verified"]:
            last_activity = get_stream_activity(ms["name"])
            time_since_data = now - last_activity
            if time_since_data > STREAM_LIVENESS_TIMEOUT_S:
                print(f"[{format_timestamp()}] [stream] {ms['name']} STALE: no audio for {time_since_data:.0f}s, restarting...")
                log_ffmpeg_stderr(ms['name'], ms["proc"], "stale stream: ")
                record_restart(ms, "stale", f"no audio for {time_since_data:.0f}s")
                kill_ffmpeg(ms["proc"])
                return start_one_stream(all_streams[i])

        # Scheduled restart
        if age >= STREAM_RESTART_S:
            print(f"[{format_timestamp()}] [stream] {ms['name']} "
                  f"scheduled restart ({age / 3600:.1f}h)")
            old_proc = ms["proc"]
            replacement = start_one_stream(all_streams[i])
            kill_ffmpeg(old_proc)
            return replacement

        return ms

    # Enhanced Watchdog with startup verification
    def stream_watchdog():
        while not stop_event.is_set():
            stop_event.wait(STREAM_HEALTH_CHECK_S)
            if stop_event.is_set():
                break
            now = time.monotonic()
            with managed_lock:
                for i, ms in enumerate(managed_streams):
                    # An exception here used to end the watchdog thread, after
                    # which no stream was ever restarted again — one feed goes
                    # quiet and stays quiet. Contain it to this stream and pass.
                    try:
                        managed_streams[i] = check_stream(i, ms, now)
                    except Exception as e:
                        print(f"[{format_timestamp()}] [stream] {ms['name']} "
                              f"watchdog error: {type(e).__name__}: {e}")
                        try:
                            stream_health[ms["name"]]["audio"].failed(
                                "watchdog_error", f"{type(e).__name__}: {e}")
                        except Exception:
                            pass

    threading.Thread(target=stream_watchdog, daemon=True).start()

    # Transcription lock
    transcribe_lock = threading.Lock()

    def record_lifecycle(event):
        if store is None:
            return
        try:
            store.events.append(event)
        except Exception as e:
            print(f"[warn] could not record {event['type']} "
                  f"({type(e).__name__}: {e})")

    started_mono = time.monotonic()
    record_lifecycle(events.process_started())

    # Heartbeat. `loop_at` is when the main loop last came round, which it does
    # at least once a second while idle; this thread beating on while it stays
    # put is a hung transcription loop, not a healthy scanner.
    started_at = events.utc_now()
    loop_at = [time.time()]
    heartbeat_streams = [
        {"name": s["name"], "group": s["group"],
         "silence_alert_s": int(s.get("silence_alert_minutes",
                                      DEFAULT_SILENCE_ALERT_MIN) * 60)}
        for s in all_streams
    ]

    def heartbeat():
        while not stop_event.is_set():
            try:
                store.kv.set("health", "heartbeat", {
                    "pid": os.getpid(),
                    "started_at": started_at,
                    "interval_s": HEARTBEAT_INTERVAL_S,
                    "loop_at": loop_at[0],
                    "queue_depth": work_queue.qsize(),
                    "streams": heartbeat_streams,
                })
            except Exception as e:
                print(f"[{format_timestamp()}] [warn] heartbeat failed "
                      f"({type(e).__name__}: {e})")
            stop_event.wait(HEARTBEAT_INTERVAL_S)

    if store is not None:
        threading.Thread(target=heartbeat, daemon=True).start()

    # Shutdown
    shutting_down = threading.Event()

    def shutdown(sig=None, frame=None, reason=None, detail=None, exit_code=0,
                 tb=None):
        # The signal handler's sys.exit unwinds through the main loop's
        # `finally`, which calls this again; the first call already did it all.
        if shutting_down.is_set():
            return
        shutting_down.set()
        if sig is not None:
            reason, detail = "signal", signal.Signals(sig).name
        elif reason is None:
            reason = "main_loop_ended"
        print("\n[exit] Shutting down...")
        # Recorded first, so a step below that hangs cannot take it with it.
        record_lifecycle(events.process_exited(
            reason, detail=detail, exit_code=exit_code, traceback=tb,
            uptime_s=time.monotonic() - started_mono))
        # Let in-flight deliveries finish before the stop flag cuts them off.
        # Whatever does not make it keeps its cursor unadvanced and goes out on
        # the next start, so this is a courtesy, not correctness.
        if output_manager is not None and output_manager.workers:
            if not output_manager.drain(timeout=5.0):
                behind = {name: n for name, n in output_manager.backlog().items() if n}
                print(f"[exit] Output backlog carried to next start: {behind}")
            for worker in output_manager.workers:
                print(f"[exit] {worker.status()}")
            output_manager.stop()
        stop_event.set()
        for p in all_pollers:
            try:
                p.stop()
            except Exception:
                pass
        with managed_lock:
            for ms in managed_streams:
                kill_ffmpeg(ms["proc"])
        if whisper_server is not None:
            whisper_server.stop()
        sys.exit(exit_code)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    # Silence monitor
    last_activity = {s["name"]: time.monotonic() for s in all_streams}

    def silence_monitor():
        while not stop_event.is_set():
            time.sleep(30)
            now = time.monotonic()
            for s in all_streams:
                idle = now - last_activity.get(s["name"], now)
                if idle > 120:
                    color = stream_color_map.get(s["name"], "")
                    reset = COLOR_RESET if not args.no_color else ""
                    print(f"[{format_timestamp()}] {color}{s['name']}{reset} (silence ~{int(idle)}s)")

    threading.Thread(target=silence_monitor, daemon=True).start()

    # --- Main processing loop ---
    def handle_chunk(stream_name, chunk_data):
        """Tone detection, transcription and output for one transmission."""
        # Look up this stream's group and outputs
        group_name = stream_group_map.get(stream_name, "default")
        group = groups.get(group_name)
        if not group:
            return
        out = group["outputs"]

        audio_np = np.frombuffer(chunk_data, dtype=np.int16).astype(np.float32) / 32768.0
        duration = len(audio_np) / SAMPLE_RATE

        color = stream_color_map.get(stream_name, "")
        reset = COLOR_RESET if not args.no_color else ""
        bold = COLOR_BOLD if not args.no_color else ""

        # Tone detection
        det = stream_tone_detectors.get(stream_name)
        if det:
            tone_events = det.feed_audio(audio_np, SAMPLE_RATE)
            for event in tone_events:
                unit = event["unit"] or "UNKNOWN (logged)"
                print(f"[{format_timestamp()}] {bold}{color}{stream_name}{reset} "
                      f"*** PAGE: {event['key']} → {unit} ***")
                out.emit(events.tone_page(group_name, stream_name, event))

        # Transcribe. The clip is written first so a whisper timeout or
        # crash cannot take the audio with it; if nothing transcribable
        # comes back it is deleted again below.
        clip = None
        if clip_store is not None:
            clip = clip_store.write(chunk_data, group_name, stream_name,
                                    duration_s=duration)

        prompt = stream_jargon.get(stream_name)
        whisper_error = []
        with transcribe_lock:
            t0 = time.monotonic()
            wav_bytes = pcm_to_wav_bytes(audio_np)
            on_error = lambda k, d: whisper_error.append((k, d))
            if whisper_server is not None:
                run = lambda beam: whisper_server.transcribe(
                    wav_bytes, prompt=prompt, beam_size=beam, on_error=on_error)
            else:
                run = lambda beam: transcribe_chunk(
                    whisper_bin, model_path, wav_bytes, prompt=prompt,
                    beam_size=beam, on_error=on_error)
            text = transcribe_with_retry(run, beam_size=BEAM_SIZE)
            elapsed = time.monotonic() - t0

        transcribe_health = stream_health.get(stream_name, {}).get("transcribe")
        if transcribe_health is not None:
            if text is None:
                kind, detail = (whisper_error[0] if whisper_error
                                else ("whisper_failed", "transcription failed"))
                transcribe_health.failed(kind, detail, context={
                    "audio_s": round(duration, 2),
                    "clip": clip["id"] if clip else None,
                })
            else:
                transcribe_health.ok()

        if text:
            print(f"[{format_timestamp()}] {color}{stream_name}{reset} "
                  f"({duration:.1f}s audio, {elapsed:.1f}s) {text}")
            out.emit(events.transcript(group_name, stream_name, text,
                                      duration_s=duration,
                                      model=model_name,
                                      latency_s=elapsed,
                                      audio=events.audio_ref(clip) if clip else None))
        elif text is None and clip is not None:
            # whisper crashed or timed out. This is precisely the audio
            # worth keeping, so the clip stays and ages out normally — no
            # event references it, but it is on disk for the retention
            # window if someone wants to hear what the GPU choked on.
            print(f"[{format_timestamp()}] {color}{stream_name}{reset} "
                  f"transcription failed; kept clip {clip['id'][:12]}")
        elif should_delete_clip(text, clip):
            # Silence, or a phrase the hallucination filter rejected. No
            # event will ever reference this clip, so it is not worth a week
            # of disk.
            clip_store.delete(clip["id"])

    try:
        while not stop_event.is_set():
            loop_at[0] = time.time()
            try:
                stream_name, chunk_data = work_queue.get(timeout=1)
            except queue.Empty:
                continue

            if chunk_data is None:
                print(f"[{format_timestamp()}] [{stream_name}] READER_SHUTDOWN signal received")
                continue

            last_activity[stream_name] = time.monotonic()

            # One transmission that cannot be processed costs that
            # transmission, not every feed and poller in the process.
            try:
                handle_chunk(stream_name, chunk_data)
            except Exception as e:
                tb = traceback.format_exc()
                print(f"[{format_timestamp()}] [{stream_name}] [error] chunk failed: "
                      f"{type(e).__name__}: {e}\n{tb}", end="")
                transcribe_health = stream_health.get(stream_name, {}).get("transcribe")
                if transcribe_health is not None:
                    transcribe_health.failed(
                        "chunk_error", f"{type(e).__name__}: {e}",
                        context={"traceback": tb.splitlines()[-12:]})

    except Exception as e:
        tb = traceback.format_exc()
        print(f"[error] main loop died: {type(e).__name__}: {e}\n{tb}", end="")
        shutdown(reason="fatal_error", detail=f"{type(e).__name__}: {e}",
                 exit_code=1, tb=tb.splitlines()[-20:])
    finally:
        shutdown()


if __name__ == "__main__":
    main()
