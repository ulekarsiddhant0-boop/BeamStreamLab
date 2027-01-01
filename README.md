# BeamStreamLab

![Java CI](https://github.com/ulekarsiddhant0-boop/BeamStreamLab/actions/workflows/ci.yml/badge.svg)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

A Java 17 Apache Beam (`2.78.0`) laboratory for distributed NYC taxi demand and revenue analytics, Kafka 4.0 KRaft event-time replay, stateful deduplication with event-time expiry timers, custom deterministic coders, Beam metrics observability, and reproducible cross-runner benchmarks (`DirectRunner`, `FlinkRunner 1.20`, and `PrismRunner`).

## Why this project exists

BeamStreamLab demonstrates the **Apache Beam Unified Model** end to end on real public data ([NYC TLC Yellow Taxi Trip Records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)):

| Dimension | Implementation |
|---|---|
| **What** | Per-zone count, integer-cent revenue, and mean trip duration via `Combine.perKey` (`Totals` monoid + `Math.addExact`) |
| **Where** | Event-time `FixedWindows` keyed on pickup timestamp in both batch (`WithTimestamps`) and Kafka stream (`createTime`) modes (`--batchGlobal=true` for global windowing) |
| **When** | `AfterWatermark.pastEndOfWindow()` with configurable early (`--earlyCount`) and late (1 element) firings plus `--latenessSeconds` |
| **How** | `accumulatingFiredPanes()`, emitting append-only revisions tagged with `PaneInfo.Timing` and `paneIndex` |
| **State & Timers** | Keyed `ValueState<Boolean>` + `TimeDomain.EVENT_TIME` expiry timer in `Deduplicate` |
| **Coders & Metrics** | Zero-reflection deterministic `TripCoder` & `TotalsCoder`; Beam `Metrics` counters (`valid_trips`, `dead_letter_trips`, `unique_trips`, `duplicate_trips`, `expired_keys`, `anomaly_trips`) |

```mermaid
flowchart LR
  TLC["NYC TLC Parquet"] --> CSV["Canonical CSV"]
  CSV --> Batch["Batch TextIO"]
  CSV --> Replay["Rate-controlled Replay"]
  Replay --> Kafka["Kafka 4.0 trips"]
  Kafka --> Validate["Validate (TupleTag + Counters)"]
  Batch --> Validate
  Validate -->|DEAD| Dead["Dead-letter topic / file"]
  Validate -->|"VALID (TripCoder)"| Mode{"mode"}
  Mode -->|stateful| Dedup["Deduplicate (ValueState + Event-Time Timer)"]
  Dedup --> Anom["Anomalies filter"]
  Dedup --> Win["FixedWindows + Watermark + Early/Late Panes"]
  Mode -->|"stream / batch"| Win
  Win --> Combine["WindowMetrics (Combine.perKey + TotalsCoder + addExact)"]
  Combine --> Sink["Kafka metrics / CSV output"]
```

## Quick start

Prerequisites: Java 17, Python 3.10+, and Docker Engine/Desktop (for Kafka streaming and broker integration tests). The checked-in Gradle wrapper pins Gradle `8.14.3` and its distribution checksum.

```sh
./gradlew check installDist
python -m unittest discover -s scripts -p "test_*.py" -v
./gradlew run --args="--mode=batch --windowSeconds=60"
python scripts/benchmark.py --size 100 1000 --runner DirectRunner --window-seconds 60
```

On Windows PowerShell, replace `./gradlew` with `.\gradlew.bat` and ensure `JAVA_HOME` points to JDK 17.

### Offline fixture (`data/fixture.csv`)

The 4-row synthetic fixture verifies both event-time windowing parity and legacy global aggregation:

- **Default (`--mode=batch --windowSeconds=60`):** Zone 20 spans two 60-second windows, producing **3 rows**:
  - `1735689600000,10,2,3000,900000.000,ON_TIME,0`
  - `1735689600000,20,1,5000,300000.000,ON_TIME,0`
  - `1735689660000,20,1,1000,600000.000,ON_TIME,0`
- **Global (`--mode=batch --batchGlobal=true`):** Produces **2 rows** (saved in [`results/fixture-demo.csv`](results/fixture-demo.csv)):
  - `global,10,2,3000,900000.000,ON_TIME,0`
  - `global,20,2,6000,450000.000,ON_TIME,0`

## Real dataset (NYC TLC Yellow Taxi)

```sh
python -m pip install pyarrow==21.0.0
python scripts/prepare_dataset.py --month 2025-01 --limit 10000
./gradlew run --args="--mode=batch --input=data/downloads/trips.csv --windowSeconds=60"
```

The script converts official parquet data to validated canonical headerless CSV: `id,pickup_epoch_ms,dropoff_epoch_ms,pickup_zone,total_cents` (UTC interpretation).

## Streaming with Kafka 4.0 (KRaft)

```sh
docker compose up -d --wait
./gradlew brokerTest
./gradlew run --args="--mode=stream --streaming=true --topic=trips"
```

In a second terminal:

```sh
./gradlew replay --args="data/fixture.csv localhost:29092 trips 100 20 42 0.1 0.1"
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic trips-metrics --from-beginning
```

Use `--mode=stateful` on a fresh topic to enable event-ID deduplication (`Deduplicate`) and high-fare alerting (`Anomalies`). For finite replays, pass `--maxRecords=N --fromBeginning=true`. Tune windows and triggers with `--windowSeconds`, `--latenessSeconds`, `--earlyCount`, and `--anomalyCents`. Each output line is:

```
window_start_ms_or_global,zone,count,cents,avg_duration_ms,pane_timing,pane_index
```

## Cross-runner parity & benchmarks

```sh
./gradlew -PallRunners installDist
./gradlew -PallRunners run --args="--runner=DirectRunner --mode=batch --windowSeconds=60 --output=output/direct-batch"
./gradlew -PallRunners run --args="--runner=FlinkRunner --mode=batch --windowSeconds=60 --output=output/flink-batch"
./gradlew -PallRunners run --args="--runner=PrismRunner --mode=batch --windowSeconds=60 --output=output/prism-batch"
python scripts/check_parity.py output/direct-batch output/flink-batch output/prism-batch
python scripts/benchmark.py --runner DirectRunner FlinkRunner PrismRunner --size 100 1000 --window-seconds 60
```

### Verified runner summary

#### Linux CI — 3-Runner Bounded Benchmark (`ci-benchmark-results`, 100 rows, 3 repeats, 60 s windows)

Verified in [GitHub Actions run `53094096949`](https://github.com/ulekarsiddhant0-boop/BeamStreamLab/actions/runs/53094096949) (`ubuntu-latest`, Java 17, Beam `2.78.0`, 2 active CPUs / 768 MiB driver heap). All 3 runners emitted `METRIC_valid_trips=4` on the fixture and matched identically on all sorted aggregate columns (`window_start,zone,count,cents,avg_duration_ms`):

| Runner | Verified | Pane Timing (batch) | Median rec/s | Median Run (ms) | Median Wall (ms) | Median Peak RSS (MiB) |
|---|---:|---|---:|---:|---:|---:|
| `DirectRunner` | 3/3 | `ON_TIME` | 69.93 | 1,430 | 3,460 | 265.8 |
| `FlinkRunner` (1.20 embedded) | 3/3 | `UNKNOWN` | 26.79 | 3,733 | 6,628 | 413.3 |
| `PrismRunner` (portable Fn API) | 3/3 | `ON_TIME` | 16.93 | 5,907 | 8,235 | 920.6 |

*Startup and harness overhead dominate at 100 rows; `PrismRunner`'s higher RSS includes its external Go/Java SDK harness alongside the driver JVM. Our parity check also surfaced a genuine Beam runner difference: Flink 1.20's bounded batch translator emits `PaneInfo.Timing.UNKNOWN` (`NO_FIRING`) on the default trigger, whereas `DirectRunner` and `PrismRunner` emit `ON_TIME`.*

#### Local Windows Smoke Comparison (`results/runner-comparison/summary.json`, 100 rows, 3 repeats)

| Runner | Verified | Median rec/s | Median Run (ms) | Median Wall (ms) | Median Peak RSS (MiB) |
|---|---:|---:|---:|---:|---:|
| `DirectRunner` | 3/3 | 21.91 | 4,564 | 16,436 | 236.1 |
| `FlinkRunner` (1.20 embedded) | 3/3 | 8.54 | 11,709 | 20,044 | 428.8 |
| `PrismRunner` | 0/3 | Blocked by Windows Application Control (error 4551) | — | — | — |

#### Finite Kafka Replay Smoke (`results/stream-smoke/summary.json`, DirectRunner, cold start included)

| Config (`rate:window_s`) | Verified | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (rec/s) | Peak RSS (MiB) |
|---|---:|---:|---:|---:|---:|---:|
| `20:5` | 3/3 | 12,308.4 | 12,561.1 | 15,677.2 | 1.21 | 324.9 |
| `100:10` | 3/3 | 14,691.1 | 14,816.7 | 15,020.4 | 1.26 | 336.5 |

*Note: Cold runner startup dominates these finite smoke measurements. `StreamBenchmark` and `scripts/stream_benchmark.py` now emit and summarize post-warmup steady-state p50/p95/p99 separately and verify `anomalies` output in `stateful` mode.*

For finite Kafka replay latency experiments:

```sh
./gradlew installDist
python scripts/stream_benchmark.py --input data/downloads/trips.csv --count 40 --mode stateful --config 20:5 100:10
```

See [benchmarks](BENCHMARKS.md), [architecture](docs/ARCHITECTURE.md), [methodology](docs/BENCHMARK_METHODOLOGY.md), [experiment results](docs/EXPERIMENT_RESULTS.md), [runner capabilities](docs/RUNNER_CAPABILITIES.md), [limitations](docs/LIMITATIONS.md), [design decisions](docs/DESIGN_DECISIONS.md), and [learning guide](docs/LEARNING_GUIDE.md).

## Transparency & license

Substantial portions of this repository were developed and reviewed with AI assistance. Before citing results in a proposal, reproduce the tests, inspect each transform, and be ready to explain the state, timer, coder, and watermark tradeoffs.

Licensed under the [Apache License 2.0](LICENSE).
