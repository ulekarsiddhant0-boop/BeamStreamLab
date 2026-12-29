# Benchmarks — BeamStreamLab

## Previously Verified Local Results (`results/`)

### Bounded Runner Comparison (`results/runner-comparison/summary.json`, 100 rows, 3 repeats, Windows)

| Runner | Verified | Median Throughput (rec/s) | Run Time (ms) | Wall Time (ms) | Peak RSS (MiB) |
|---|---:|---:|---:|---:|---:|
| `DirectRunner` | 3/3 | 21.91 | 4,564 | 16,436 | 236.1 |
| `FlinkRunner` (1.20 embedded) | 3/3 | 8.54 | 11,709 | 20,044 | 428.8 |
| `PrismRunner` | 0/3 | Blocked by Windows Application Control (error 4551) | — | — | — |

### Finite Kafka Replay Smoke (`results/stream-smoke/summary.json`, DirectRunner, cold start included)

| Config (`count:window_s`) | Verified | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (rec/s) | RSS (MiB) |
|---|---:|---:|---:|---:|---:|---:|
| `20:5` | 3/3 | 12,308.4 | 12,561.1 | 15,677.2 | 1.21 | 324.9 |
| `100:10` | 3/3 | 14,691.1 | 14,816.7 | 15,020.4 | 1.26 | 336.5 |

*Note: Cold runner startup dominates these finite smoke measurements. `StreamBenchmark` now reports post-warmup steady-state percentiles separately, and Linux CI in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) exercises `DirectRunner`, `FlinkRunner`, and `PrismRunner` together (bypassing the Windows WDAC block on Prism).*

## Reproducible Commands

```sh
./gradlew check
./gradlew -PallRunners run --args="--runner=PrismRunner --mode=batch --output=output/prism-batch"
docker compose up -d --wait
./gradlew brokerTest
python scripts/benchmark.py --size 100 1000 --runner DirectRunner
```
