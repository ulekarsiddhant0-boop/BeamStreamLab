"""Verify byte-equivalent sorted outputs and empty dead-letter files across Beam runners."""
import argparse
from pathlib import Path


def read_sorted_lines(path: Path) -> list[str]:
    return sorted(line.strip() for line in path.read_text(encoding="utf-8").splitlines() if line.strip())


def check_parity(prefixes: list[Path], require_non_empty: bool = True) -> None:
    if len(prefixes) < 2:
        raise ValueError("Provide at least two output prefixes to compare")
    baseline_prefix = prefixes[0]
    baseline = read_sorted_lines(baseline_prefix.with_suffix(".csv"))
    if require_non_empty and not baseline:
        raise AssertionError(f"Baseline output is empty: {baseline_prefix}.csv")
    for prefix in prefixes:
        dead_path = Path(f"{prefix}-dead")
        if dead_path.exists():
            dead = [l for l in dead_path.read_text(encoding="utf-8").splitlines() if l.strip()]
            if dead:
                raise AssertionError(f"Unexpected dead-letter rows in {dead_path}: {dead[:5]}")
        current = read_sorted_lines(prefix.with_suffix(".csv"))
        if current != baseline:
            raise AssertionError(
                f"Parity mismatch between {baseline_prefix}.csv and {prefix}.csv:\n"
                f"  baseline: {baseline}\n"
                f"  current:  {current}"
            )
    print(f"Parity verified across {len(prefixes)} outputs ({len(baseline)} sorted rows each).")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prefixes", nargs="+", type=Path,
                        help="Output prefixes (without .csv / -dead suffix)")
    args = parser.parse_args()
    check_parity(args.prefixes)


if __name__ == "__main__":
    main()
