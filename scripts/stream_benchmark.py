"""Run finite Kafka performance experiments and preserve only verified metrics."""
import argparse
import csv
import json
import os
import platform
import re
import subprocess
import time
from html import escape
from pathlib import Path
from benchmark import execute

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, default=Path("data/fixture.csv"))
    parser.add_argument("--broker", default="localhost:29092")
    parser.add_argument("--count", type=int, default=20)
    parser.add_argument("--config", nargs="+", default=["20:5", "100:10"],
                        help="rate:windowSeconds combinations")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path, default=Path("output/stream-benchmark"))
    args = parser.parse_args()
    if args.count < 1 or args.repetitions < 3:
        parser.error("positive count and at least three repetitions required")
    args.output.mkdir(parents=True, exist_ok=True)
    java = str(Path(os.environ["JAVA_HOME"]) / "bin" / "java") if "JAVA_HOME" in os.environ else "java"
    results = []
    fields = ["count", "target_rate", "window_seconds", "seed", "producer_ms", "pipeline_wall_ms",
              "audit_latency_p50_ms", "audit_latency_p95_ms", "audit_latency_p99_ms", "verified_windows"]
    for config in args.config:
        rate, window = config.split(":")
        for repetition in range(1, args.repetitions + 1):
            row = dict(config=config, repetition=repetition)
            start = time.perf_counter()
            try:
                process, peak = execute([java, "-XX:ActiveProcessorCount=2", "-Xmx768m",
                    "-cp", "build/install/BeamStreamLab/lib/*", "lab.beam.StreamBenchmark",
                    str(args.input), args.broker, str(args.count), rate, window, str(args.seed)])
                row["peak_local_rss_bytes"] = peak
                log = process.stdout + process.stderr
                (args.output / f"{rate}-{window}-{repetition}.log").write_text(log, encoding="utf-8")
                match = re.search(r"STREAM_RESULT=([^\r\n]+)", log)
                if process.returncode or not match:
                    raise RuntimeError(f"exit={process.returncode}; see log")
                row.update(dict(zip(fields, map(float, match.group(1).split(",")), strict=True)))
                row["observed_records_per_second"] = args.count * 1000 / max(row["pipeline_wall_ms"], 1)
                row["status"] = "verified"
            except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
                row["status"] = f"failed: {exc}"
            row["process_wall_ms"] = round((time.perf_counter() - start) * 1000)
            results.append(row)
            print(row, flush=True)
            columns = sorted(set().union(*(item.keys() for item in results)))
            with (args.output / "results.csv").open("w", newline="") as file:
                writer = csv.DictWriter(file, fieldnames=columns)
                writer.writeheader()
                writer.writerows(results)
            (args.output / "results.json").write_text(json.dumps({
                "environment": {"os": platform.platform(), "logical_cpus": os.cpu_count(),
                                "beam": "2.78.0", "kafka": "4.0.0"},
                "configuration": vars(args), "runs": results}, indent=2, default=str))
    valid = [row for row in results if row["status"] == "verified"]
    maximum = max((row["audit_latency_p99_ms"] for row in valid), default=1)
    rows = []
    for row in valid:
        label = escape(row["config"])
        value = row["audit_latency_p99_ms"]
        rows.append(f'<p>{label} / #{row["repetition"]} | p50 {row["audit_latency_p50_ms"]:.0f} ms '
                    f'| p95 {row["audit_latency_p95_ms"]:.0f} ms | p99 {value:.0f} ms</p>'
                    f'<div style="height:18px;background:#2563eb;width:{100*value/maximum:.2f}%"></div>')
    (args.output / "report.html").write_text(
        '<!doctype html><meta charset="utf-8"><title>Kafka audit latency</title>'
        '<main style="max-width:900px;margin:40px auto;font:16px system-ui">'
        '<h1>Verified finite Kafka audit latency</h1><p>Producer-to-consumer observed latency; '
        'includes runner warm-up and finite source batching.</p>' + ("".join(rows) or "<p>No verified runs.</p>")
        + '</main>', encoding="utf-8")
    if any(row["status"] != "verified" for row in results):
        raise SystemExit(1)
if __name__ == "__main__":
    main()
