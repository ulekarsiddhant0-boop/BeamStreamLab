"""Repeat bounded analytics with an independent correctness oracle."""
import argparse
import csv
import json
import os
import platform
import random
import re
import subprocess
import time
import threading
import sys
from pathlib import Path
from collections import defaultdict

def execute(command):
    """Sample local process-tree RSS when psutil is installed."""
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
                    stop.wait(.1)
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

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--runner", nargs="+", default=["DirectRunner"])
    p.add_argument("--size", nargs="+", type=int, default=[100, 1000])
    p.add_argument("--repetitions", type=int, default=3)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--input", type=Path, default=Path("data/fixture.csv"))
    p.add_argument("--output", type=Path, default=Path("output/benchmark"))
    p.add_argument("--prism-location", type=Path, help="Optional verified local Prism executable")
    p.add_argument("--command", help="Optional command with | separating arguments")
    args = p.parse_args()
    if args.repetitions < 3 or min(args.size) < 1:
        p.error("at least three repetitions and positive sizes are required")
    args.output.mkdir(parents=True, exist_ok=True)
    source = [line.split(",") for line in args.input.read_text().splitlines() if line]
    if not source:
        p.error("input contains no records")
    records = []
    for size in args.size:
        work = args.output / f"workload-{size}.csv"
        oracle = defaultdict(lambda: [0, 0, 0])
        rng = random.Random(args.seed)
        with work.open("w") as f:
            for i in range(size):
                _, pickup, dropoff, zone, cents = rng.choice(source)
                f.write(f"bench-{i},{pickup},{dropoff},{zone},{cents}\n")
                value = oracle[int(zone)]
                value[0] += 1
                value[1] += int(cents)
                value[2] += int(dropoff) - int(pickup)
        for runner in args.runner:
            for repetition in range(1, args.repetitions + 1):
                prefix = args.output / f"{runner}-{size}-{repetition}"
                java = str(Path(os.environ["JAVA_HOME"]) / "bin" / "java") if "JAVA_HOME" in os.environ else "java"
                launcher = args.command.split("|") if args.command else [
                    java, "-XX:ActiveProcessorCount=2", "-Xmx768m", "-cp", "build/install/BeamStreamLab/lib/*", "lab.beam.Main"]
                command = launcher + [
                    f"--runner={runner}", "--mode=batch", f"--input={work}", f"--output={prefix}"]
                if runner == "PrismRunner" and args.prism_location:
                    command.append(f"--prismLocation={args.prism_location.resolve()}")
                if runner == "FlinkRunner":
                    command.append("--parallelism=2")
                start = time.perf_counter()
                row = dict(runner=runner, size=size, repetition=repetition, seed=args.seed)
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
                    actual = {}
                    for line in prefix.with_suffix(".csv").read_text().splitlines():
                        _, zone, count, cents, avg, *_ = line.split(",")
                        if int(zone) in actual:
                            raise RuntimeError("duplicate aggregate output")
                        actual[int(zone)] = (int(count), int(cents), float(avg))
                    expected = {k: (v[0], v[1], v[2]/v[0]) for k, v in oracle.items()}
                    correct = actual.keys() == expected.keys() and all(
                        actual[k][:2] == expected[k][:2] and abs(actual[k][2]-expected[k][2]) < .001
                        for k in expected)
                    if not correct:
                        raise RuntimeError("output differs from oracle")
                    row["status"] = "verified"
                    row["records_per_second"] = size * 1000 / max(row["run_ms"], 1)
                except (OSError, RuntimeError, subprocess.TimeoutExpired, ValueError) as exc:
                    row["status"] = f"failed: {exc}"
                records.append(row)
                print(row, flush=True)
    metadata = {"os": platform.platform(), "cpu": platform.processor(),
                "logical_cpus": os.cpu_count(), "python": sys.version, "java": "17", "beam": "2.78.0", "configuration": vars(args)}
    try:
        import psutil
        metadata["physical_ram_bytes"] = psutil.virtual_memory().total
    except ImportError:
        pass
    (args.output / "results.json").write_text(json.dumps(
        {"environment": metadata, "runs": records}, indent=2, default=str))
    fields = sorted(set().union(*(row.keys() for row in records)))
    with (args.output / "results.csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=fields)
        writer.writeheader()
        writer.writerows(records)
    verified = [r for r in records if r["status"] == "verified"]
    maximum = max((r["records_per_second"] for r in verified), default=1)
    bars = "".join(f'<p>{r["runner"]} / {r["size"]} / #{r["repetition"]}: '
                   f'{r["records_per_second"]:.1f} records/s</p><div style="background:#2563eb;height:18px;'
                   f'width:{r["records_per_second"]/maximum*100:.2f}%"></div>' for r in verified)
    (args.output / "report.html").write_text(
        '<!doctype html><meta charset="utf-8"><title>Beam benchmark</title>'
        '<main style="max-width:900px;margin:40px auto;font:16px system-ui">'
        '<h1>Verified bounded analytics throughput</h1>' + (bars or "<p>No verified runs.</p>") + '</main>')
    if len(verified) != len(records):
        raise SystemExit(1)
if __name__ == "__main__":
    main()
