"""Run finite Kafka performance experiments and preserve only verified metrics."""
import argparse
import csv
import json
import os
import platform
import re
import statistics
import subprocess
import time
from collections import defaultdict
from html import escape
from pathlib import Path
from benchmark import execute

STREAM_FIELDS = [
    ("mode", str),
    ("count", int),
    ("target_rate", float),
    ("window_seconds", int),
    ("seed", int),
    ("producer_ms", int),
    ("pipeline_wall_ms", int),
    ("audit_latency_p50_ms", float),
    ("audit_latency_p95_ms", float),
    ("audit_latency_p99_ms", float),
    ("steady_latency_p50_ms", float),
    ("steady_latency_p95_ms", float),
    ("steady_latency_p99_ms", float),
    ("verified_windows", int),
]


def parse_stream_result(payload):
    """Parse the 14-field STREAM_RESULT line emitted by lab.beam.StreamBenchmark."""
    parts = [part.strip() for part in payload.split(",")]
    if len(parts) != len(STREAM_FIELDS):
        raise ValueError(f"Expected {len(STREAM_FIELDS)} STREAM_RESULT fields, got {len(parts)}")
    parsed = {}
    for (name, caster), raw in zip(STREAM_FIELDS, parts, strict=True):
        parsed[name] = caster(raw)
    if parsed["mode"] not in ("stream", "stateful"):
        raise ValueError(f"Unexpected stream mode: {parsed['mode']}")
    return parsed


def summarize_streams(results):
    """Compute per-(mode, config) medians across verified runs."""
    grouped = defaultdict(list)
    for row in results:
        grouped[(row.get("mode", "stream"), row["config"])].append(row)
    summary = {}
    for (mode, config), rows in sorted(grouped.items()):
        verified = [r for r in rows if r["status"] == "verified"]
        key = f"{mode}:{config}"
        if not verified:
            summary[key] = {"mode": mode, "config": config, "verified": 0, "total": len(rows)}
            continue
        rss_values = [r["peak_local_rss_bytes"] / (1024 * 1024)
                      for r in verified if r.get("peak_local_rss_bytes") is not None]
        summary[key] = {
            "mode": mode,
            "config": config,
            "verified": len(verified),
            "total": len(rows),
            "producer_ms": statistics.median(r["producer_ms"] for r in verified),
            "pipeline_wall_ms": statistics.median(r["pipeline_wall_ms"] for r in verified),
            "observed_records_per_second": statistics.median(r["observed_records_per_second"] for r in verified),
            "audit_latency_p50_ms": statistics.median(r["audit_latency_p50_ms"] for r in verified),
            "audit_latency_p95_ms": statistics.median(r["audit_latency_p95_ms"] for r in verified),
            "audit_latency_p99_ms": statistics.median(r["audit_latency_p99_ms"] for r in verified),
            "steady_latency_p50_ms": statistics.median(r["steady_latency_p50_ms"] for r in verified),
            "steady_latency_p95_ms": statistics.median(r["steady_latency_p95_ms"] for r in verified),
            "steady_latency_p99_ms": statistics.median(r["steady_latency_p99_ms"] for r in verified),
            "peak_rss_mib": statistics.median(rss_values) if rss_values else None,
        }
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("data/fixture.csv"))
    parser.add_argument("--broker", default="localhost:29092")
    parser.add_argument("--count", type=int, default=20)
    parser.add_argument("--mode", choices=["stream", "stateful"], default="stream")
    parser.add_argument("--runner", default="DirectRunner")
    parser.add_argument("--config", nargs="+", default=["20:5", "100:10"],
                        help="rate:windowSeconds combinations")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path, default=Path("output/stream-benchmark"))
    args = parser.parse_args()
    if args.count < 1 or args.repetitions < 1:
        parser.error("positive count and repetitions required")
    args.output.mkdir(parents=True, exist_ok=True)
    java = (str(Path(os.environ["JAVA_HOME"]) / "bin" / "java")
            if "JAVA_HOME" in os.environ else "java")
    results = []
    for config in args.config:
        rate, window = config.split(":")
        for repetition in range(1, args.repetitions + 1):
            row = dict(mode=args.mode, runner=args.runner, config=config, repetition=repetition)
            start = time.perf_counter()
            try:
                process, peak = execute([
                    java, "-XX:ActiveProcessorCount=2", "-Xmx768m",
                    "-cp", "build/install/BeamStreamLab/lib/*", "lab.beam.StreamBenchmark",
                    str(args.input), args.broker, str(args.count), rate, window,
                    str(args.seed), args.mode, args.runner,
                ])
                row["peak_local_rss_bytes"] = peak
                log = process.stdout + process.stderr
                (args.output / f"{args.mode}-{rate}-{window}-{repetition}.log").write_text(
                    log, encoding="utf-8"
                )
                match = re.search(r"STREAM_RESULT=([^\r\n]+)", log)
                if process.returncode or not match:
                    raise RuntimeError(f"exit={process.returncode}; see log")
                row.update(parse_stream_result(match.group(1)))
                row["observed_records_per_second"] = args.count * 1000 / max(row["pipeline_wall_ms"], 1)
                row["status"] = "verified"
            except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
                row["status"] = f"failed: {exc}"
            row["process_wall_ms"] = round((time.perf_counter() - start) * 1000)
            results.append(row)
            print(row, flush=True)
            columns = sorted(set().union(*(item.keys() for item in results)))
            with (args.output / "results.csv").open("w", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(file, fieldnames=columns)
                writer.writeheader()
                writer.writerows(results)
            summary = summarize_streams(results)
            (args.output / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
            (args.output / "results.json").write_text(json.dumps({
                "environment": {
                    "os": platform.platform(),
                    "logical_cpus": os.cpu_count(),
                    "beam": "2.78.0",
                    "kafka": "4.0.0",
                },
                "configuration": vars(args),
                "runs": results,
                "summary": summary,
            }, indent=2, default=str), encoding="utf-8")

    valid = [row for row in results if row["status"] == "verified"]
    maximum = max((row["audit_latency_p99_ms"] for row in valid), default=1)
    rows_html = []
    for row in valid:
        label = escape(f"{row['mode']} {row['config']} / #{row['repetition']}")
        value = row["audit_latency_p99_ms"]
        steady_p95 = row["steady_latency_p95_ms"]
        rows_html.append(
            f"<p>{label} | overall p50 {row['audit_latency_p50_ms']:.0f} ms "
            f"| p95 {row['audit_latency_p95_ms']:.0f} ms | p99 {value:.0f} ms "
            f"| steady p95 {steady_p95:.0f} ms</p>"
            f"<div style='height:18px;background:#2563eb;width:{100 * value / maximum:.2f}%'></div>"
            f"<div style='height:10px;background:#10b981;margin-top:2px;width:{100 * steady_p95 / maximum:.2f}%'></div>"
        )
    (args.output / "report.html").write_text(
        "<!doctype html><meta charset='utf-8'><title>Kafka audit latency</title>"
        "<main style='max-width:900px;margin:40px auto;font:16px system-ui'>"
        "<h1>Verified finite Kafka audit latency</h1>"
        "<p>Blue = overall p99 (includes cold start); Green = post-warmup steady-state p95.</p>"
        + ("".join(rows_html) or "<p>No verified runs.</p>")
        + "</main>",
        encoding="utf-8",
    )
    if any(row["status"] != "verified" for row in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
