# Benchmarks — BeamStreamLab

## Previously Verified Local Results (`results/`)

### Bounded Runner Comparison (`results/runner-comparison/summary.json`, 100 rows, 3 repeats, Windows)

| Runner | Verified | Median Throughput (rec/s) | Run Time (ms) | Wall Time (ms) | Peak RSS (MiB) |
|---|---:|---:|---:|---:|---:|
| `DirectRunner` | 3/3 | 21.91 | 4,564 | 16,436 | 236.1 |
| `FlinkRunner` (1.20 embedded) | 3/3 | 8.54 | 11,709 | 20,044 | 428.8 |
| `PrismRunner` | 0/3 | Blocked by Windows Application Control (error 4551) | — | — | — |

### Finite Kafka Replay Smoke (`results/stream-smoke/summary.json`, DirectRunner, cold start included)

| Config (`rate:window_s`) | Verified | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (rec/s) | RSS (MiB) |
|---|---:|---:|---:|---:|---:|---:|
| `20:5` | 3/3 | 12,308.4 | 12,561.1 | 15,677.2 | 1.21 | 324.9 |
| `100:10` | 3/3 | 14,691.1 | 14,816.7 | 15,020.4 | 1.26 | 336.5 |

*Note: Cold runner startup dominates these finite smoke measurements. `StreamBenchmark` and `scripts/stream_benchmark.py` now emit and summarize both overall (cold-start included) and post-warmup steady-state p50/p95/p99 latencies separately, and Linux CI in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) verifies `DirectRunner`, `FlinkRunner`, and `PrismRunner` parity and runs a 3-runner bounded benchmark artifact on every push.*

## Reproducible Commands

```sh
./gradlew check installDist
python -m unittest discover -s scripts -p "test_*.py" -v
./gradlew -PallRunners installDist
./gradlew -PallRunners run --args="--runner=DirectRunner --mode=batch --windowSeconds=60 --output=output/direct-batch"
./gradlew -PallRunners run --args="--runner=FlinkRunner --mode=batch --windowSeconds=60 --output=output/flink-batch"
./gradlew -PallRunners run --args="--runner=PrismRunner --mode=batch --windowSeconds=60 --output=output/prism-batch"
python scripts/check_parity.py output/direct-batch output/flink-batch output/prism-batch
python scripts/benchmark.py --size 100 1000 --runner DirectRunner --window-seconds 60
docker compose up -d --wait
./gradlew brokerTest
python scripts/stream_benchmark.py --input data/downloads/trips.csv --count 40 --mode stateful --config 20:5 100:10
```
