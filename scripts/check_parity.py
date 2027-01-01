"""Verify semantic output parity and empty dead-letter files across Apache Beam runners.

By default compares the canonical aggregate columns:
  (window_start_ms_or_global, zone, count, cents, avg_duration_ms)
because bounded batch runners differ in PaneInfo.Timing (e.g., Flink 1.20 batch
emits UNKNOWN while DirectRunner emits ON_TIME on the default trigger).
Pass --strict-pane to require identical pane_timing and pane_index as well.
"""
import argparse
from pathlib import Path


def read_sorted_rows(path: Path, strict_pane: bool = False) -> list[str]:
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        if strict_pane:
            rows.append(line)
        else:
            fields = line.split(",")
            if len(fields) < 5:
                raise ValueError(f"Expected at least 5 CSV columns in {path}, got: {line}")
            rows.append(",".join(fields[:5]))
    return sorted(rows)


def read_timings(path: Path) -> set[str]:
    timings = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        fields = [f.strip() for f in line.split(",")]
        if len(fields) >= 6:
            timings.add(fields[5])
    return timings


def check_parity(prefixes: list[Path], require_non_empty: bool = True,
                 strict_pane: bool = False) -> None:
    if len(prefixes) < 2:
        raise ValueError("Provide at least two output prefixes to compare")
    baseline_prefix = prefixes[0]
    baseline = read_sorted_rows(baseline_prefix.with_suffix(".csv"), strict_pane=strict_pane)
    if require_non_empty and not baseline:
        raise AssertionError(f"Baseline output is empty: {baseline_prefix}.csv")
    timing_notes = []
    for prefix in prefixes:
        dead_path = Path(f"{prefix}-dead")
        if dead_path.exists():
            dead = [l for l in dead_path.read_text(encoding="utf-8").splitlines() if l.strip()]
            if dead:
                raise AssertionError(f"Unexpected dead-letter rows in {dead_path}: {dead[:5]}")
        csv_path = prefix.with_suffix(".csv")
        current = read_sorted_rows(csv_path, strict_pane=strict_pane)
        if current != baseline:
            raise AssertionError(
                f"Parity mismatch between {baseline_prefix}.csv and {csv_path}:\n"
                f"  baseline: {baseline}\n"
                f"  current:  {current}"
            )
        timings = sorted(read_timings(csv_path))
        timing_notes.append(f"{prefix.name}={','.join(timings) or 'none'}")
    mode = "strict" if strict_pane else "semantic"
    print(
        f"Parity verified ({mode}) across {len(prefixes)} outputs "
        f"({len(baseline)} sorted rows each). Pane timings: {'; '.join(timing_notes)}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prefixes", nargs="+", type=Path,
                        help="Output prefixes (without .csv / -dead suffix)")
    parser.add_argument("--strict-pane", action="store_true",
                        help="Require identical pane_timing and pane_index across runners")
    args = parser.parse_args()
    check_parity(args.prefixes, strict_pane=args.strict_pane)


if __name__ == "__main__":
    main()
