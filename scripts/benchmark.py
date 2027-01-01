"""Repeat bounded analytics with an independent correctness oracle."""
import argparse
import csv
import json
import os
import platform
import random
import re
import statistics
import subprocess
import sys
import threading
import time
from collections import defaultdict
from html import escape
from pathlib import Path


def execute(command):
    """Run a subprocess and sample local process-tree RSS when psutil is installed."""
    peak = None
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True) as child:
        stop = threading.Event()

        def sample():
            nonlocal peak
            try:
                import psutil
                process = psutil.Process(child.pid)
                while not stop.is_set():
                    try:
                        rss = process.memory_info().rss
                        for worker in process.children(recursive=True):
                            try:
                                rss += worker.memory_info().rss
                            except psutil.Error:
                                pass
                        peak = max(peak or 0, rss)
                    except psutil.Error:
                        break
                    stop.wait(0.1)
            except ImportError:
                pass

        sampler = threading.Thread(target=sample, daemon=True)
        sampler.start()
        try:
            stdout, stderr = child.communicate(timeout=300)
        except subprocess.TimeoutExpired:
            child.kill()
            child.communicate()
            raise
        finally:
            stop.set()
            sampler.join()
        return subprocess.CompletedProcess(command, child.returncode, stdout, stderr), peak


def compute_oracle(records, window_seconds=60, batch_global=False):
    """Compute expected (window_key, zone) -> (count, cents, avg_duration_ms)."""
    totals = defaultdict(lambda: [0, 0, 0])
    window_ms = window_seconds * 1000
    for pickup_s, dropoff_s, zone_s, cents_s in records:
        pickup = int(pickup_s)
        dropoff = int(dropoff_s)
        zone = int(zone_s)
        cents = int(cents_s)
        window_key = "global" if batch_global else str((pickup // window_ms) * window_ms)
        bucket = totals[(window_key, zone)]
        bucket[0] += 1
        bucket[1] += cents
        bucket[2] += dropoff - pickup
    return {k: (v[0], v[1], v[2] / v[0]) for k, v in totals.items()}


def parse_metrics_csv(text):
    """Parse Beam WindowMetrics CSV rows keyed by (window_key, zone)."""
    actual = {}
    for line in text.splitlines():
        if not line.strip():
            continue
        window_key, zone_s, count_s, cents_s, avg_s, *_ = line.split(",")
        key = (window_key, int(zone_s))
        if key in actual:
            raise RuntimeError(f"duplicate aggregate output for {key}")
        actual[key] = (int(count_s), int(cents_s), float(avg_s))
    return actual


def verify_output(actual, expected, tolerance=0.001):
    """Return True iff every (window_key, zone) count, cents and mean duration match."""
    return actual.keys() == expected.keys() and all(
        actual[k][:2] == expected[k][:2] and abs(actual[k][2] - expected[k][2]) < tolerance
        for k in expected
    )


def summarize(records):
    """Compute per-(runner, size) median summary statistics for verified runs."""
    grouped = defaultdict(list)
    for row in records:
        grouped[(row["runner"], row["size"])].append(row)
    summary = {}
    for (runner, size), rows in sorted(grouped.items()):
        verified = [r for r in rows if r["status"] == "verified"]
        key = f"{runner}:{size}"
        if not verified:
            summary[key] = {
                "runner": runner,
                "size": size,
                "verified": 0,
                "total": len(rows),
                "error": rows[0].get("status", "failed"),
            }
            continue
        rss_values = [r["peak_local_rss_bytes"] / (1024 * 1024)
                      for r in verified if r.get("peak_local_rss_bytes") is not None]
        summary[key] = {
            "runner": runner,
            "size": size,
            "verified": len(verified),
            "total": len(rows),
            "median_throughput": statistics.median(r["records_per_second"] for r in verified),
            "median_run_ms": statistics.median(r["run_ms"] for r in verified),
            "median_wall_ms": statistics.median(r["wall_ms"] for r in verified),
            "median_peak_rss_mib": statistics.median(rss_values) if rss_values else None,
        }
    return summary


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runner", nargs="+", default=["DirectRunner"])
    p.add_argument("--size", nargs="+", type=int, default=[100, 1000])
    p.add_argument("--repetitions", type=int, default=3)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--window-seconds", type=int, default=60)
    p.add_argument("--batch-global", action="store_true",
                   help="Aggregate in a single global window instead of fixed event-time windows")
    p.add_argument("--input", type=Path, default=Path("data/fixture.csv"))
    p.add_argument("--output", type=Path, default=Path("output/benchmark"))
    p.add_argument("--prism-location", type=Path, help="Optional verified local Prism executable")
    p.add_argument("--command", help="Optional command with | separating arguments")
    args = p.parse_args()
    if args.repetitions < 3 or min(args.size) < 1 or args.window_seconds < 1:
        p.error("at least three repetitions, positive sizes, and positive window seconds are required")
    args.output.mkdir(parents=True, exist_ok=True)
    source = [line.split(",") for line in args.input.read_text(encoding="utf-8").splitlines() if line.strip()]
    if not source:
        p.error("input contains no records")

    records = []
    for size in args.size:
        work = args.output / f"workload-{size}.csv"
        sampled = []
        rng = random.Random(args.seed)
        with work.open("w", encoding="utf-8") as f:
            for i in range(size):
                _, pickup, dropoff, zone, cents = rng.choice(source)
                f.write(f"bench-{i},{pickup},{dropoff},{zone},{cents}\n")
                sampled.append((pickup, dropoff, zone, cents))
        expected = compute_oracle(sampled, window_seconds=args.window_seconds,
                                  batch_global=args.batch_global)
        for runner in args.runner:
            for repetition in range(1, args.repetitions + 1):
                prefix = args.output / f"{runner}-{size}-{repetition}"
                java = (str(Path(os.environ["JAVA_HOME"]) / "bin" / "java")
                        if "JAVA_HOME" in os.environ else "java")
                launcher = args.command.split("|") if args.command else [
                    java, "-XX:ActiveProcessorCount=2", "-Xmx768m",
                    "-cp", "build/install/BeamStreamLab/lib/*", "lab.beam.Main",
                ]
                command = launcher + [
                    f"--runner={runner}",
                    "--mode=batch",
                    f"--input={work}",
                    f"--output={prefix}",
                    f"--windowSeconds={args.window_seconds}",
                    f"--batchGlobal={'true' if args.batch_global else 'false'}",
                ]
                if runner == "PrismRunner" and args.prism_location:
                    command.append(f"--prismLocation={args.prism_location.resolve()}")
                if runner == "FlinkRunner":
                    command.append("--parallelism=2")
                start = time.perf_counter()
                row = dict(
                    runner=runner,
                    size=size,
                    repetition=repetition,
                    seed=args.seed,
                    window_seconds=args.window_seconds,
                    batch_global=args.batch_global,
                )
                try:
                    result, peak = execute(command)
                    row["peak_local_rss_bytes"] = peak
                    row["wall_ms"] = round((time.perf_counter() - start) * 1000)
                    log = result.stdout + result.stderr
                    prefix.with_suffix(".log").write_text(log, encoding="utf-8")
                    match = re.search(r"RUN_MS=(\d+)", log)
                    if result.returncode or not match:
                        raise RuntimeError(f"exit={result.returncode}; see log")
                    row["run_ms"] = int(match.group(1))
                    row["startup_and_teardown_ms"] = row["wall_ms"] - row["run_ms"]
                    dead_path = Path(f"{prefix}-dead")
                    if dead_path.exists():
                        dead_lines = [l for l in dead_path.read_text(encoding="utf-8").splitlines() if l.strip()]
                        if dead_lines:
                            raise RuntimeError(f"unexpected dead-letter records: {len(dead_lines)}")
                    actual = parse_metrics_csv(prefix.with_suffix(".csv").read_text(encoding="utf-8"))
                    if not verify_output(actual, expected):
                        raise RuntimeError(
                            f"output differs from oracle (actual={len(actual)} keys, expected={len(expected)} keys)"
                        )
                    row["verified_keys"] = len(actual)
                    row["status"] = "verified"
                    row["records_per_second"] = size * 1000 / max(row["run_ms"], 1)
                except (OSError, RuntimeError, subprocess.TimeoutExpired, ValueError) as exc:
                    row["status"] = f"failed: {exc}"
                records.append(row)
                print(row, flush=True)

    metadata = {
        "os": platform.platform(),
        "cpu": platform.processor(),
        "logical_cpus": os.cpu_count(),
        "python": sys.version,
        "java": "17",
        "beam": "2.78.0",
        "configuration": vars(args),
    }
    try:
        import psutil
        metadata["physical_ram_bytes"] = psutil.virtual_memory().total
    except ImportError:
        pass
    summary = summarize(records)
    (args.output / "results.json").write_text(
        json.dumps({"environment": metadata, "runs": records, "summary": summary}, indent=2, default=str),
        encoding="utf-8",
    )
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    fields = sorted(set().union(*(row.keys() for row in records)))
    with (args.output / "results.csv").open("w", newline="", encoding="utf-8") as out:
        writer = csv.DictWriter(out, fieldnames=fields)
        writer.writeheader()
        writer.writerows(records)

    verified = [r for r in records if r["status"] == "verified"]
    maximum = max((r["records_per_second"] for r in verified), default=1)
    summary_rows_list = []
    for s in summary.values():
        if s["verified"]:
            rss = (f"{s['median_peak_rss_mib']:.1f}"
                   if s.get("median_peak_rss_mib") is not None else "n/a")
            summary_rows_list.append(
                f"<tr><td>{escape(s['runner'])}</td><td>{s['size']}</td>"
                f"<td>{s['verified']}/{s['total']}</td>"
                f"<td>{s['median_throughput']:.2f}</td>"
                f"<td>{s['median_run_ms']:.0f}</td>"
                f"<td>{s['median_wall_ms']:.0f}</td>"
                f"<td>{rss}</td></tr>"
            )
        else:
            summary_rows_list.append(
                f"<tr><td>{escape(s['runner'])}</td><td>{s['size']}</td>"
                f"<td>0/{s['total']}</td><td colspan='4'>{escape(s['error'])}</td></tr>"
            )
    summary_rows = "".join(summary_rows_list)
    bars = "".join(
        f"<p>{escape(r['runner'])} / {r['size']} / #{r['repetition']}: "
        f"{r['records_per_second']:.1f} records/s ({r['run_ms']} ms)</p>"
        f"<div style='background:#2563eb;height:18px;width:{r['records_per_second'] / maximum * 100:.2f}%'></div>"
        for r in verified
    )
    mode_label = "global window" if args.batch_global else f"{args.window_seconds}s fixed event-time windows"
    (args.output / "report.html").write_text(
        "<!doctype html><meta charset='utf-8'><title>Beam benchmark</title>"
        "<main style='max-width:900px;margin:40px auto;font:16px system-ui'>"
        "<h1>Verified bounded analytics throughput</h1>"
        f"<p>Mode: {escape(mode_label)} | Seed: {args.seed} | Repetitions: {args.repetitions}</p>"
        "<table border='1' cellpadding='6' cellspacing='0' style='border-collapse:collapse;width:100%'>"
        "<tr><th>Runner</th><th>Size</th><th>Verified</th><th>Median rec/s</th>"
        "<th>Median run ms</th><th>Median wall ms</th><th>Median RSS MiB</th></tr>"
        f"{summary_rows}</table><h2>Per-run throughput</h2>"
        + (bars or "<p>No verified runs.</p>")
        + "</main>",
        encoding="utf-8",
    )
    if len(verified) != len(records):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
