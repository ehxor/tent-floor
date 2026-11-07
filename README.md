# Tent Floor

Live transcription and monitoring of emergency radio scanner streams with two-tone pager detection, CAD incident polling, and web-based feed display.

## Features

- **Live Transcription**: Real-time speech-to-text using [whisper.cpp](https://github.com/ggerganov/whisper.cpp) with GPU acceleration (Vulkan/Metal)
- **Two-Tone Pager Detection**: Identifies Motorola Quick Call II / Plectron paging tones and maps them to specific units
- **PulsePoint Integration**: Polls PulsePoint CAD data for incident tracking and unit status updates
- **Nanaimo Fire API**: Monitors Nanaimo Fire Rescue's public incident feed
- **BC Wildfire Tracking**: Polls BC Wildfire Service for wildfire incidents within a configurable geographic polygon, tracking status, size, and fire-of-note changes
- **Multi-Stream Support**: Process multiple scanner streams simultaneously with group-based configuration
- **Durable State**: Shared sqlite store so pollers survive restarts without replaying or dropping incidents
- **Web Feed**: Cloudflare Workers-based live feed with auto-refresh UI
- **Admin UI**: Local web page for searching transcripts and playing the matching audio
- **Discord Integration**: Optional Discord webhook notifications

## Requirements

- Python 3.8+
- [whisper.cpp](https://github.com/ggerganov/whisper.cpp) built with GPU support (`-DGGML_VULKAN=ON` or `-DGGML_METAL=ON`)
- FFmpeg (for stream decoding)
- Cloudflare account (optional, for creating a web feed)

## Installation

1. Install Python dependencies:

```bash
pip install -r requirements.txt
```

2. Clone and build whisper.cpp:

```bash
git clone https://github.com/ggerganov/whisper.cpp
cd whisper.cpp

# Linux (Vulkan)
cmake -B build -DGGML_VULKAN=ON
cmake --build build -j$(nproc)

# macOS (Metal)
cmake -B build -DGGML_METAL=ON
cmake --build build -j$(sysctl -n hw.ncpu)

# Download model
./models/download-ggml-model.sh large-v3
```

3. (Optional) Deploy the web feed:

```bash
cd web/scanner-feed
npx wrangler deploy                    # creates the FeedLog Durable Object
npx wrangler secret put INGEST_TOKEN   # the scanner's write token
npx wrangler secret put READER_TOKEN   # optional; unlocks full transcript replay
```

The KV namespace the old ring buffer used is still bound but unused, so a rollback to the previous Worker finds its data. Drop it from `wrangler.toml` once v1 has bedded in.

## Feed API

The Worker is an append-only event log. Consumers read it two ways over the same cursor — a live tail for what is happening now, replay for what was missed.

| Route | Purpose |
|-------|---------|
| `GET /v1/stream?since=<ulid>` | Live tail (SSE). Backfills the gap from `since` before going live. |
| `GET /v1/events?since=<ulid>&limit=` | Replay, oldest first. Returns `has_more` and a `cursor`. |
| `POST /v1/ingest` | A batch of envelopes. Idempotent on event id. Needs `INGEST_TOKEN`. |
| `GET /lines` | Deprecated v0 shape, still what the feed page polls. |
| `POST /ingest` | Deprecated v0 shape, one rendered line. |

Event ids are ULIDs, which sort lexicographically in time order. The SSE `id:` field is that id, so a browser's automatic `Last-Event-ID` on reconnect is already a valid `since=`:

```js
const feed = new EventSource("https://your-feed.workers.dev/v1/stream");
feed.addEventListener("transcript.final", (e) => {
  const event = JSON.parse(e.data);
  console.log(event.stream, event.data.text);
});
```

```bash
curl -N https://your-feed.workers.dev/v1/stream
curl "https://your-feed.workers.dev/v1/events?since=01K2ZQ8XJ4M7VN0C3R5T9WBFHD"
```

### Access tiers

Reading is tiered by depth rather than being all-or-nothing:

- **Anyone** can tail the feed live and look back one hour. That is roughly what a scanner in a kitchen already offers.
- **`public` events** — CAD, wildfire, tone pages — are readable at any depth. They are restructured from APIs the agencies already publish, so republishing them is not a new disclosure.
- **`sensitive` events** — transcripts — need `READER_TOKEN` beyond the live window. Radio is broadcast and gone until we write it down, and an indexed archive of it is a different object.
- **Clip URLs** are stripped for unauthenticated readers; the rest of the `audio` block stays, so a consumer can still tell a transcript with audio from one without.

An `EventSource` cannot set headers, so `/v1/stream?token=…` is accepted as well as `Authorization: Bearer`.

The schema and its stability policy are in [`docs/architecture.md`](docs/architecture.md). `render.plain` exists so the old page keeps working and is **not** part of the stable contract — parse `data`.

## Secrets

Secrets are kept out of `config.json` (which is tracked in git) and read from
the environment instead. Any string in the config may reference an environment
variable as `${VAR}`; unset variables expand to an empty string and log a
warning at startup.

Copy `.env.example` to `.env` (gitignored) and fill it in:

```bash
cp .env.example .env
set -a; . ./.env; set +a
python scanner_transcribe_gpu.py --config config.json
```

| Variable | Purpose |
|----------|---------|
| `BROADCASTIFY_USERNAME` | Broadcastify premium login, for `audio.broadcastify.com` streams |
| `BROADCASTIFY_PASSWORD` | Broadcastify premium password |
| `SCANNER_FEED_TOKEN_VANCOUVER_ISLAND` | Ingest token for the Vancouver Island Worker feed |
| `SCANNER_FEED_TOKEN_INTERIOR` | Ingest token for the Interior Worker feed |

Broadcastify credentials are sent as an HTTP basic auth header rather than as
userinfo in the stream URL, which keeps the plaintext password out of the
process list. Basic auth is only base64, so treat this as obfuscation rather
than protection on a shared host. If an `audio.broadcastify.com` stream is
configured without credentials, the program exits with an error instead of
retrying a 401 forever.

## Configuration

Create a `config.json` (see `config.json` in this repo for an example):

```json
{
  "whisper": {
    "model": "large-v3"
  },
  "groups": {
    "vancouver-island": {
      "outputs": {
        "feed_url": "https://your-feed.workers.dev",
        "feed_token": "your-ingest-token",
        "discord_webhook": "https://discordapp.com/api/webhooks/..."
      },
      "streams": [
        {
          "name": "Mid Island",
          "url": "https://icecast0.scanbc.com/nanaimo",
          "jargon": "jargon.txt",
          "tone_lookup": "tone_lookup_vancouver_island.json"
        }
      ],
      "pollers": [
        {
          "type": "pulsepoint",
          "agency": "EMS1201",
          "unit_prefix": ["1"]
        },
        {
          "type": "bc_wildfire",
          "polygon": [[-121.5, 51.5], [-119.0, 51.5], [-119.0, 49.5], [-121.5, 49.5]],
          "fire_centre_code": "50"
        }
      ]
    }
  }
}
```

### Configuration Fields

| Field | Description |
|-------|-------------|
| `whisper.bin` | Path to whisper-cli binary (auto-detected if omitted) |
| `whisper.model` | Model name (default: `large-v3`) |
| `store.path` | Sqlite file holding poller state (default: `tentfloor.db`) |
| `store.retention_days` | How long to keep records after they leave a feed (default: `30`) |
| `store.enabled` | Set `false` to fall back to in-memory change detection |
| `audio.enabled` | Keep an Opus clip for each transcript (default: `true`) |
| `audio.dir` | Where clips are written (default: `clips`) |
| `audio.retention_days` | How long clips are kept (default: `7`) |
| `audio.bitrate` | Opus bitrate (default: `16k`) |
| `groups` | Named groups of streams + outputs |
| `outputs.feed_url` | Cloudflare Worker URL for web feed |
| `outputs.feed_token` | Bearer token for feed ingestion (use `${VAR}`, see [Secrets](#secrets)) |
| `outputs.discord_webhook` | Optional Discord webhook URL (use `${VAR}` if kept secret) |
| `streams[].url` | Stream URL; `audio.broadcastify.com` hosts get basic auth automatically |
| `streams[].jargon` | File with local terms for transcription context |
| `streams[].tone_lookup` | Path to tone lookup JSON for this stream (optional) |
| `pollers[].type` | `pulsepoint`, `nanaimo_fire`, or `bc_wildfire` |

### BC Wildfire Poller

Polls the BC Wildfire Service API every 10 minutes for active wildfires, filtered to a geographic polygon. Emits events when a fire's status, estimated size, fire-of-note designation, or name changes.

| Field | Required | Description |
|-------|----------|-------------|
| `polygon` | No | Array of `[lon, lat]` pairs (GeoJSON order) defining the area of interest (min 3 points). Compatible with exports from tools like geojson.io. If omitted, all incidents returned for the given fire centre are tracked |
| `fire_centre_code` | No | Fire centre code to pre-filter the API query (e.g. `50` for Kamloops) |

If `polygon` is set, only fires whose coordinates fall inside it are tracked. Use `--dump` in standalone mode to test your polygon against live data.

## Audio Clips

Each transcript keeps the audio it came from. whisper hallucinates — that is what `hallucinations.txt` exists to paper over — so a transcript on its own gives you no way to tell a clean transcription from an invented one. The clip is the ground truth, and the raw material for growing `jargon.txt`.

Clips are encoded to Opus at `audio.bitrate` (default 16 kbps mono), which is transparent for dispatch voice and about 16× smaller than the WAV whisper already reads. That works out to roughly 2 kB per second of speech: a stream carrying an hour of actual transmissions per day costs about 50 MB across the 7 day retention, six hours a day about 300 MB.

The clip is written *before* transcription, so a whisper timeout or crash cannot take the audio with it — when whisper fails, the clip stays on disk for the retention window, which is exactly the audio you would want to hear. A transmission that simply had nothing transcribable has its clip deleted again; nothing will ever reference it. Files are named by the sha256 of the audio, so identical audio is stored once.

Clips expire faster than the events that mention them. An expired clip leaves the transcript intact with a dead reference; the text is the record, the audio is the short-lived evidence behind it. Expiry and orphan collection run hourly as well as at startup — the scanner is built to stay up for months, so a startup-only sweep would never fire.

This needs **ffmpeg built with libopus** — the same ffmpeg already required for stream decoding, but check `ffmpeg -encoders | grep libopus` if clips do not appear. Without it the scanner logs a warning and runs with clips disabled rather than falling back to WAV, which would be 16× the disk for the same week. `--no-audio` or `audio.enabled: false` turns them off deliberately; `--no-store` disables them too, since the clip index lives in the state store.

## Admin UI

A local web page for searching transcripts and playing the audio behind them, so finding a call does not mean `sqlite3` and hand-written `json_extract` queries against sha256-named files.

Run it on the transcription machine, alongside the scanner:

```bash
python admin_ui.py --db tentfloor.db --clips clips
# http://127.0.0.1:8842
```

Type a phrase, filter by stream or date, and hit play on any result. Matches are highlighted, and a transcript whose clip has already expired says so rather than offering a play button that 404s.

### Filtering hallucinations

Each result carries a **"not speech — add to filter"** button. whisper invents phrases on silence, and reading the archive is where you notice them, so that is where it should be possible to add one to `hallucinations.txt`.

The phrase is editable before it is added, and that matters: the scanner filters each *line* whisper emits, while a stored transcript is those lines joined with spaces. Adding a multi-line transcript verbatim would never match anything. Trim it to just the invented phrase.

Additions are appended atomically and de-duplicated, and the scanner reloads the file every five minutes, so a new filter takes effect on its own.

This is the only thing the admin UI writes — and it writes a text file, not the database. Pass `--read-only` to remove the button entirely and leave search and playback.

### Safety

This is an admin tool, not part of the public feed:

- It opens the store **read-only**, so it cannot disturb the running scanner. Reads are safe alongside the scanner's writes because the store is in WAL mode.
- It binds to **localhost** by default. Binding anywhere else refuses to start without `--token`, because it serves transcribed emergency radio and the audio behind it with no access control of its own. With a token, reach it as `http://host:8842/?token=…` — the page carries it into every request, including the audio element, which cannot send an `Authorization` header.
- Clip ids from a URL are never used to build a filesystem path. The id must be sha256-shaped, the path comes from the database, and it is checked to be inside the clips directory before anything is served.
- Writes require a custom request header and a same-origin `Origin`. A localhost server is reachable from any page the browser visits, and a plain `<form>` post cannot set a custom header.

| Flag | Default | Purpose |
|------|---------|---------|
| `--db` | `tentfloor.db` | State store to read |
| `--clips` | `clips` | Clips directory |
| `--hallucinations` | `hallucinations.txt` | Filter file the button appends to |
| `--read-only` | off | Disable the button; search and playback only |
| `--host` | `127.0.0.1` | Bind address; anything else needs `--token` |
| `--port` | `8842` | Port |
| `--token` | none | Require this bearer token |
| `--verbose` | off | Log every request |

Playback needs a browser that handles Ogg Opus — Firefox and Chrome have for years; Safari only in recent versions. If a clip downloads instead of playing, that is the likely cause.

## Evaluating Whistle

`tools/eval_whistle.py` re-transcribes the most recent clips with [Whistle](https://github.com/cactus-compute/needle#whistle), a 16.9 MB CPU-only speech-to-text model, and scores each result against the whisper transcript stored beside it (issue #15). It opens the store read-only and writes nothing but the report files you ask for.

```bash
pip install cactus-needle            # Whistle; weights download on first use
python tools/eval_whistle.py --db tentfloor.db --clips clips -n 100 --jargon jargon.txt --csv whistle.csv
```

The score is **word error rate**: word-level edit distance (substitutions + deletions + insertions) divided by the whisper word count. Character error rate is reported too, so a near miss ("Lanceville" for "Lantzville") reads differently from garbage. Both sides are normalised first (the Whisper normaliser if `whisper-normalizer` is installed, otherwise a built-in one), so "Engine 3," and "engine three" count as the same. whisper is the reference, not the truth, so read the number as disagreement and listen to the worst rows before blaming either model.

## State Store

Every poller detects change by comparing the current poll against what it saw last time. That comparison state lives in a single sqlite file (`store.path`), shared by all of them.

Without it, each poller had to choose between two wrong behaviours on restart: PulsePoint re-announced every active incident, while Nanaimo Fire and BC Wildfire silently swallowed their entire first poll and lost anything that appeared while the process was down. With durable state, neither is necessary — a restart reports exactly what changed while you were away.

Each poller gets its own `scope` within the shared tables, derived from its group and type. That matters because the shipped config watches the same PulsePoint agency twice with different unit prefixes; without scoping, those two views would each treat the other's incidents as missing and flap between cleared and re-declared on every poll.

Records stay queryable after they leave a feed — `gone_at` is set rather than the row deleted — and a sweep at startup drops anything gone longer than `retention_days`.

### First run

The pollers no longer suppress their first poll, so starting against an empty database treats everything currently active as new. Seed it once at cutover:

```bash
python scanner_transcribe_gpu.py --config config.json --seed
```

That runs one poll of each source, records the results, and announces nothing. Then start normally. Running `--seed` again later is harmless.

### Inspecting

```bash
python store.py --db tentfloor.db            # row counts per table
python store.py --db tentfloor.db --health   # is each poller and stream working?
python store.py --db tentfloor.db --health --history --health-limit 100  # and what happened
python store.py --db tentfloor.db --sweep    # force a retention sweep

sqlite3 tentfloor.db \
  "SELECT name, stage_code, size_ha FROM wildfires WHERE gone_at IS NULL"
```

### Poller health

A poller that cannot reach its upstream records `poller.error` into the event
log, and records `poller.recovered` with the length of the outage when it comes
back. These are the answer to "the feed went quiet and I don't know why": they
name the cause, they outlive the terminal the poller was printing to, and
`--health` reads them back.

The first failure of a run is recorded immediately, an unchanged failure is
re-recorded every five minutes rather than every poll, and a failure of a
different kind starts a new run. They are **not** delivered to Discord or the
web feed — see `SUPPRESSED_TYPES` in `outputs.py` if you would rather be paged
than have to look.

```bash
sqlite3 tentfloor.db \
  "SELECT ts, json_extract(body,'$.data.kind'), json_extract(body,'$.data.consecutive')
     FROM events WHERE type = 'poller.error' ORDER BY seq DESC LIMIT 10"
```

### Stream health

Each audio stream records `stream.error` and `stream.recovered` with the same
policy, one run per stage, named by `data.component`:

| component    | covers                                                         | kinds                                                                                       |
|--------------|----------------------------------------------------------------|---------------------------------------------------------------------------------------------|
| `audio`      | ffmpeg and the reader — every watchdog restart and why          | `ffmpeg_exit`, `stalled`, `eof`, `startup_failed`, `stale`, `read_error`, `thread_error`, `watchdog_error` |
| `queue`      | handing a transmission to whisper                              | `queue_full` (the GPU is falling behind and audio is being dropped)                          |
| `transcribe` | whisper, and anything else that failed one transmission        | `whisper_exit`, `whisper_timeout`, `whisper_failed`, `chunk_error` (with `data.traceback`)  |

`audio` errors carry the last lines ffmpeg wrote (`data.stderr`), its exit code,
how long it had been up and how long since it last produced audio. `--health`
prints the stderr lines under each entry.

```bash
sqlite3 tentfloor.db \
  "SELECT ts, stream, json_extract(body,'$.data.component'), json_extract(body,'$.data.detail')
     FROM events WHERE type LIKE 'stream.%' ORDER BY seq DESC LIMIT 20"
```

### Process health

The scanner records `process.started` when it comes up and `process.exited`
when it goes down, with `data.reason` (`signal`, `fatal_error`,
`main_loop_ended`), the exit code, uptime and — for a fatal error — the
traceback. `--health` shows the latest as `scanner process  running` or
`STOPPED`. An exception while processing one transmission no longer stops the
process: it is recorded as a `transcribe` `chunk_error` and the loop carries on.
A process that is killed outright (`kill -9`, power loss) records nothing, so a
`process.started` that follows another with no `process.exited` between them
means exactly that.

### Monitoring: `/healthz`

`admin_ui.py` serves `GET /healthz`: `200` when the scanner is working, `503`
when it is not, with a JSON body whose `problems` say why. It lives in the
admin UI rather than the scanner so that it still answers when the scanner
process is gone. It reads:

- **the heartbeat** — a `kv` row (`health/heartbeat`) the scanner rewrites every
  30s, carrying its pid, start time, queue depth and when the transcription
  loop last came round. Three missed beats means the process is gone (with its
  recorded exit reason, if it left one); a fresh beat with a loop older than
  3 minutes means the loop is stuck.
- **health events since that process started** — any stream stage or poller in
  an open failure run older than 2 minutes. Younger ones are listed under
  `pending` without failing the check, so one PulsePoint timeout does not page.
- **transcripts** — any stream with none for longer than its
  `silence_alert_minutes` (default 240). This is the failure where ffmpeg is
  fine and nothing is transcribed. Set it per stream, above that feed's longest
  normal overnight lull:

  ```json
  {"name": "Kamloops", "url": "...", "silence_alert_minutes": 150}
  ```

The body carries no transcript text. With `--token`, pass it as
`Authorization: Bearer <token>` (or `?token=`, which ends up in logs).

For Uptime Kuma: an **HTTP(s)** monitor on `http://<host>:8842/healthz`, the
token as a Bearer header, accepted status codes `200-299`, a 60s interval and a
couple of retries. Run Kuma on a different machine and the same monitor also
catches this machine or its network going down.

Pass `--no-store` (or set `store.enabled` to `false`) to run without it. Change detection then falls back to memory and restarts re-announce everything — the pre-store behaviour.

### PulsePoint and AWS WAF

In September 2026 PulsePoint put `api.pulsepoint.org/v1/webapp` behind AWS WAF.
Every request without a token now returns `202` with an empty body and
`x-amzn-waf-action: challenge`. The poller reports this as `waf_challenge` and
says a retry will not help, because it will not.

`web.pulsepoint.org` loads AWS's WAF JavaScript SDK, which solves the challenge
and hands the page a token. `waf_token.py` does the same thing in a real
browser, calling the SDK's documented `getToken()`. Nothing reimplements or
forges the challenge — if the browser cannot solve it, the mint fails like any
other error and is recorded as one.

```bash
pip install playwright && playwright install chromium

python waf_token.py --mint     # print a token
python waf_token.py --check    # mint one, then use it against the live API
```

Measured against the live API on 2026-09-24:

| | |
|---|---|
| Token lifetime | ~300s (the AWS default immunity time) |
| Accepted as | `x-aws-waf-token` header **or** `aws-waf-token` cookie |
| Bound to client? | No — a token minted on one host works from another IP and TLS stack |

Five minutes is the constraint that shapes everything else. A token cannot be
supplied by hand, so one is minted on demand and cached in the `kv` table,
shared by every PulsePoint poller in the process, and refreshed a minute before
it is due to expire. Each mint runs in a short-lived subprocess that is killed
if it hangs — a wedged browser inside the scanner would otherwise need a
restart, taking the radio streams down with it.

The TTL is an optimisation, not the correctness condition. A `waf_challenge`
response invalidates the cached token and forces one fresh mint, so if
PulsePoint changes the immunity time it costs a single wasted request rather
than an outage.

**Playwright is optional.** Without it the scanner runs exactly as before and
the PulsePoint poller reports `waf_challenge`, naming the missing dependency in
the health event so it is obvious from `--health` rather than a traceback. The
other pollers are unaffected.

## Usage

Run with config file (recommended):

```bash
set -a; . ./.env; set +a          # load secrets (see Secrets above)
python scanner_transcribe_gpu.py --config config.json --seed   # first run only
python scanner_transcribe_gpu.py --config config.json
```

Quick single-stream mode:

```bash
python scanner_transcribe_gpu.py https://stream-url.example.com/stream \
  --jargon jargon.txt \
  --whisper-bin ./whisper.cpp/build/bin/whisper-cli
```

## Tuning

### Jargon File (`jargon.txt`)

Provides context terms to improve transcription accuracy for local place names, unit identifiers, and dispatch terminology:

```
# Place names
Nanaimo
Parksville
Qualicum

# Units
Nanaimo Engine 3
Nanaimo Rescue 1

# Dispatch terms
Code 3
Structure fire
BCEHS
```

### Tone Lookup (per-stream)

Tone lookup is configured per-stream via the `tone_lookup` field in each stream entry. Each stream points to its own lookup JSON file mapping two-tone frequency pairs to unit names. This allows different regions to have separate, non-overlapping tone mappings.

```json
{
  "634.1/600.9": "Honeymoon Bay Fire Department",
  "1210.0/1277.5": "120-Alpha-3"
}
```

Each stream gets its own `TwoToneDetector` instance, so tone state is fully isolated between streams. Unknown tones are logged per-stream to `unknown_tones_{stream_name}.log` (e.g., `unknown_tones_mid_island.log`). Lookup files are reloaded every 5 minutes.

Streams without a `tone_lookup` entry skip tone detection entirely. Use `--no-tones` to disable tone detection for all streams.

Listen to dispatches after unknown tones and add mappings to the appropriate stream's lookup file to identify future pages.

### VAD Parameters

In `scanner_transcribe_gpu.py`, adjust for your audio:

| Parameter | Default | Description |
|-----------|---------|-------------|
| `SPECTRAL_FLUX_THRESHOLD` | 0.5 | Speech detection sensitivity |
| `SILENCE_TO_SPLIT_MS` | 600 | Silence duration to split transmissions |
| `MIN_TRANSMISSION_S` | 1.0 | Minimum transmission length to transcribe |

## Standalone Pollers

Run PulsePoint poller alone:

```bash
python pulsepoint_poller.py --agency EMS1201 --unit-prefix 1
```

Run Nanaimo Fire poller alone:

```bash
python nanaimo_fire_poller.py
```

Run BC Wildfire poller alone (polygon defines the area of interest):

```bash
python bc_wildfire_poller.py --polygon "-121.5,51.5 -119.0,51.5 -119.0,49.5 -121.5,49.5" --dump
python bc_wildfire_poller.py --polygon "-121.5,51.5 -119.0,51.5 -119.0,49.5 -121.5,49.5" --fire-centre 50
```

## Tests

Stdlib `unittest`, no dependencies beyond what the project already needs:

```bash
python -m unittest discover tests
```

The suite covers the shared reconciliation machinery (`tests/test_store.py`), restart and scope-isolation semantics (`tests/test_restart.py`), and equivalence against the pre-store trackers (`tests/test_equivalence.py`).

That last one is the important one. `tests/legacy_trackers.py` holds frozen copies of the tracker classes as they were before the sqlite port, and the equivalence tests replay the same snapshots through both, asserting the emitted events — and their formatted Discord and feed output — match exactly.

Those tests run against synthetic snapshots built from the fields each poller reads. To validate against what the APIs actually return, capture real ones:

```bash
python tools/capture_fixtures.py --source pulsepoint --agency EMS1201
sleep 120
python tools/capture_fixtures.py --source pulsepoint --agency EMS1201

python tools/capture_fixtures.py --replay fixtures/pulsepoint --unit-prefix 1
```

Capture a few snapshots minutes apart so consecutive files contain real transitions. `--replay` feeds them through both trackers and prints any divergence. Once it passes on real data for all three sources, `tests/legacy_trackers.py` has done its job and can be deleted.

## Sample Streams

BC scanner streams (ScanBC, Broadcastify):

| Region | URL | Auth |
|--------|-----|------|
| Nanaimo/Mid Island | `https://icecast0.scanbc.com/nanaimo` | none |
| Kamloops | `https://icecast0.scanbc.com/kamloops` | none |
| Cowichan Valley | `https://audio.broadcastify.com/44935.mp3` | premium |
| Comox Valley | `https://audio.broadcastify.com/31760.mp3` | premium |
| North Island | `https://audio.broadcastify.com/21518.mp3` | premium |

Broadcastify retired the old unauthenticated `broadcastify.cdnstream1.com/<id>`
endpoints; that host no longer accepts connections, so those URLs fail with a
TCP timeout. Live feeds now go through HLS in the browser player, or through
the premium "Static URL" MP3 endpoints above, which is what this project uses.
The feed IDs themselves are unchanged.

## License

MIT
