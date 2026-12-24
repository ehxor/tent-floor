#!/usr/bin/env python3
"""
tools/bench_whisper_server.py — whisper-cli vs whisper-server on our own clips.

The scanner's transcription worker spends ~2.1s of a typical ~2.4s
transmission in whisper-cli loading large-v3 from disk; whisper-server loads
it once. This measures what that buys on real traffic, and checks that it
costs nothing in output: the same recent clips go through both paths, with
each stream's jargon prompt, and the two transcripts are compared.

    python tools/bench_whisper_server.py -n 100
    python tools/bench_whisper_server.py -n 50 --stream Kelowna --csv bench.csv

Both paths are the scanner's own functions (transcribe_chunk and
transcribe_chunk_server), fed the same decoded audio, so a difference in
text is a difference between the binaries and not between two decodings of
the clip. The order alternates clip by clip so neither path always gets the
warmer page cache.

Safe beside a live scanner: the store is opened read-only, and the server is
started on its own port (--port, default 8179) and stopped at the end. It
does compete with the scanner for the GPU, so expect some noise in timings
while the radio is busy.
"""

import argparse
import csv
import statistics as st
import sys
import time
from pathlib import Path

import numpy as np

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "tools"))

import scanner_transcribe_gpu as stg  # noqa: E402
from eval_whistle import (  # noqa: E402
    connect_readonly, decode_clip, make_normalizer, recent_transcripts, render_diff,
    resolve_clip, score,
)


def fit(xs, ys):
    """Least squares y = a + b*x: a is the per-call cost, b the per-second one."""
    mx, my = st.mean(xs), st.mean(ys)
    sxx = sum((x - mx) ** 2 for x in xs)
    b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sxx if sxx else 0.0
    return my - b * mx, b


def pctl(values, p):
    return st.quantiles(values, n=100)[p - 1] if len(values) > 1 else values[0]


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Time whisper-cli against whisper-server on recent clips.")
    parser.add_argument("--config", default=str(REPO / "config.json"),
                        help="For each stream's jargon prompt")
    parser.add_argument("--db", default="tentfloor.db", help="State store (opened read-only)")
    parser.add_argument("--clips", default="clips", help="Clip directory")
    parser.add_argument("-n", "--count", type=int, default=100, help="How many recent clips")
    parser.add_argument("--stream", help="Only this stream")
    parser.add_argument("--port", type=int, default=8179,
                        help="Port for the benchmark's own whisper-server")
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--whisper-bin", default=None)
    parser.add_argument("--server-bin", default=None,
                        help="whisper-server to test (default: beside whisper-cli)")
    parser.add_argument("--model-path", default=None)
    parser.add_argument("--worst", type=int, default=10, help="Show this many differing pairs")
    parser.add_argument("--csv", help="Write per-clip results here")
    parser.add_argument("--ffmpeg", default="ffmpeg")
    args = parser.parse_args(argv)

    config = stg.load_config(args.config)
    stg.HALLUCINATIONS.update(stg.load_hallucinations(str(REPO / "hallucinations.txt")))
    prompts = {s["name"]: s["jargon_prompt"] for s in config["all_streams"]}
    w_cfg = config["whisper"]
    whisper_bin = args.whisper_bin or w_cfg.get("bin") or stg.find_whisper_bin()
    model_path = (args.model_path or w_cfg.get("model_path")
                  or stg.find_model_file(w_cfg.get("model", "large-v3")))
    server_bin = args.server_bin or str(Path(whisper_bin).with_name("whisper-server"))

    conn = connect_readonly(args.db)
    candidates = recent_transcripts(conn, args.count, stream=args.stream)
    conn.close()
    clips = []
    for c in reversed(candidates):
        path = resolve_clip(c["clip_path"], c["clip_id"], args.clips)
        if path is None:
            continue
        try:
            pcm = np.frombuffer(decode_clip(path, args.ffmpeg), dtype=np.float32)
        except Exception as e:
            print(f"[bench] skip {c['clip_id'][:12]}: {e}")
            continue
        clips.append((c, stg.pcm_to_wav_bytes(pcm), len(pcm) / stg.SAMPLE_RATE))
    if not clips:
        raise SystemExit("no transcripts with a stored clip matched")

    server = stg.WhisperServer(server_bin, whisper_bin, model_path,
                               port=args.port, threads=args.threads)
    t0 = time.monotonic()
    server.start()
    if not server.wait_ready():
        tail = " | ".join(server.stderr_tail.snapshot()[-5:])
        server.stop()
        raise SystemExit(f"whisper-server did not come up: {tail}")
    load_s = time.monotonic() - t0
    url = server.base_url + "/inference"
    print(f"[bench] {len(clips)} clips; whisper-server up in {load_s:.1f}s on :{args.port}")

    _, normalize = make_normalizer("auto")
    rows = []
    try:
        for i, (c, wav, audio_s) in enumerate(clips):
            prompt = prompts.get(c["stream"])
            row = {"clip_id": c["clip_id"], "stream": c["stream"], "audio_s": audio_s}

            def run_cli():
                t = time.perf_counter()
                row["cli_text"] = stg.transcribe_chunk(whisper_bin, model_path, wav,
                                                       prompt=prompt)
                row["cli_s"] = time.perf_counter() - t

            def run_server():
                t = time.perf_counter()
                row["server_text"] = stg.transcribe_chunk_server(url, wav, prompt=prompt)
                row["server_s"] = time.perf_counter() - t

            for run in ((run_cli, run_server) if i % 2 == 0 else (run_server, run_cli)):
                run()
            if row["cli_text"] is not None and row["server_text"] is not None:
                row["score"] = score(row["cli_text"], row["server_text"], normalize)
            rows.append(row)
            print(f"\r[bench] {i + 1}/{len(clips)}", end="", flush=True)
        print()
    finally:
        server.stop()

    ok = [r for r in rows if r.get("score")]
    failed = len(rows) - len(ok)
    cli = [r["cli_s"] for r in ok]
    srv = [r["server_s"] for r in ok]
    audio = [r["audio_s"] for r in ok]
    ca, cb = fit(audio, cli)
    sa, sb = fit(audio, srv)
    same = sum(1 for r in ok if r["score"]["word_edits"] == 0)
    edits = sum(r["score"]["word_edits"] for r in ok)
    words = sum(r["score"]["ref_words"] for r in ok)

    print(f"\n{len(ok)} clips, {sum(audio):.0f}s of audio, mean {st.mean(audio):.1f}s"
          + (f" ({failed} failed on one side)" if failed else ""))
    print(f"{'':16s}{'mean':>8s}{'p50':>8s}{'p90':>8s}{'p99':>8s}   fit")
    for name, ts, a, b in (("whisper-cli", cli, ca, cb), ("whisper-server", srv, sa, sb)):
        print(f"{name:16s}{st.mean(ts):7.2f}s{pctl(ts, 50):7.2f}s{pctl(ts, 90):7.2f}s"
              f"{pctl(ts, 99):7.2f}s   {a:.2f}s + {b:.3f} x audio")
    print(f"speed-up: {sum(cli) / sum(srv):.1f}x total worker time")
    print(f"output: {same}/{len(ok)} identical after normalising; "
          f"word disagreement {edits}/{words} = {edits / words if words else 0:.1%}")

    differing = sorted((r for r in ok if r["score"]["word_edits"]),
                       key=lambda r: -r["score"]["word_edits"])[:args.worst]
    if differing:
        print(f"\nDiffering pairs (cli -> server), worst {len(differing)}:")
        for r in differing:
            print(f"  {r['stream']:18s} {r['clip_id'][:12]}  {render_diff(r['score']['ops'])}")

    if args.csv:
        with open(args.csv, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["clip_id", "stream", "audio_s", "cli_s", "server_s",
                        "word_edits", "cli_text", "server_text"])
            for r in rows:
                w.writerow([r["clip_id"], r["stream"], f"{r['audio_s']:.2f}",
                            f"{r['cli_s']:.3f}", f"{r['server_s']:.3f}",
                            r["score"]["word_edits"] if r.get("score") else "",
                            r["cli_text"], r["server_text"]])
        print(f"\n[bench] wrote {args.csv}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
