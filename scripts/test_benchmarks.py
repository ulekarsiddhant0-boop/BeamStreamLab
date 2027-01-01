"""Unit tests for benchmark oracles, STREAM_RESULT parsing, and cross-runner parity."""
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import benchmark
import check_parity
import stream_benchmark


class BenchmarkScriptsTest(unittest.TestCase):
    def test_fixture_windowed_oracle_splits_zone_20(self):
        rows = [
            line.split(",")[1:]
            for line in (Path(__file__).resolve().parent.parent / "data" / "fixture.csv")
            .read_text(encoding="utf-8")
            .splitlines()
            if line.strip()
        ]
        windowed = benchmark.compute_oracle(rows, window_seconds=60, batch_global=False)
        self.assertEqual(
            windowed,
            {
                ("1735689600000", 10): (2, 3000, 900000.0),
                ("1735689600000", 20): (1, 5000, 300000.0),
                ("1735689660000", 20): (1, 1000, 600000.0),
            },
        )
        glob = benchmark.compute_oracle(rows, window_seconds=60, batch_global=True)
        self.assertEqual(
            glob,
            {
                ("global", 10): (2, 3000, 900000.0),
                ("global", 20): (2, 6000, 450000.0),
            },
        )

    def test_parse_metrics_csv_allows_same_zone_across_windows(self):
        text = (
            "1735689600000,10,2,3000,900000.000,ON_TIME,0\n"
            "1735689600000,20,1,5000,300000.000,ON_TIME,0\n"
            "1735689660000,20,1,1000,600000.000,ON_TIME,0\n"
        )
        parsed = benchmark.parse_metrics_csv(text)
        self.assertEqual(len(parsed), 3)
        self.assertEqual(parsed[("1735689660000", 20)], (1, 1000, 600000.0))

    def test_parse_metrics_csv_rejects_duplicate_window_zone(self):
        text = (
            "1735689600000,10,2,3000,900000.000,ON_TIME,0\n"
            "1735689600000,10,1,1000,600000.000,ON_TIME,0\n"
        )
        with self.assertRaisesRegex(RuntimeError, "duplicate aggregate output"):
            benchmark.parse_metrics_csv(text)

    def test_parse_stream_result_14_fields(self):
        sample = "stateful,40,20.000,5,42,2100,12450,800.125,950.500,1010.000,120.250,180.750,210.000,4"
        parsed = stream_benchmark.parse_stream_result(sample)
        self.assertEqual(parsed["mode"], "stateful")
        self.assertEqual(parsed["count"], 40)
        self.assertAlmostEqual(parsed["target_rate"], 20.0)
        self.assertEqual(parsed["window_seconds"], 5)
        self.assertAlmostEqual(parsed["steady_latency_p95_ms"], 180.75)
        self.assertEqual(parsed["verified_windows"], 4)

    def test_parse_stream_result_rejects_legacy_10_fields(self):
        with self.assertRaisesRegex(ValueError, "Expected 14"):
            stream_benchmark.parse_stream_result("20,20,5,42,1000,15000,12000,12500,15000,3")

    def test_check_parity_semantic_and_strict(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            direct = root / "direct"
            flink = root / "flink"
            direct.with_suffix(".csv").write_text(
                "w1,10,1,100,100.000,ON_TIME,0\nw0,10,1,50,50.000,ON_TIME,0\n"
            )
            flink.with_suffix(".csv").write_text(
                "w0,10,1,50,50.000,UNKNOWN,0\nw1,10,1,100,100.000,UNKNOWN,0\n"
            )
            Path(f"{direct}-dead").write_text("")
            Path(f"{flink}-dead").write_text("")
            # Semantic parity passes across Flink batch UNKNOWN vs Direct ON_TIME.
            check_parity.check_parity([direct, flink])
            with self.assertRaisesRegex(AssertionError, "Parity mismatch"):
                check_parity.check_parity([direct, flink], strict_pane=True)

            flink.with_suffix(".csv").write_text("w0,10,1,51,50.000,UNKNOWN,0\n")
            with self.assertRaisesRegex(AssertionError, "Parity mismatch"):
                check_parity.check_parity([direct, flink])


if __name__ == "__main__":
    unittest.main()
