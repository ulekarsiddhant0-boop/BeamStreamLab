# BeamStreamLab

A Java 17 Apache Beam laboratory for inspecting taxi demand, revenue, event-time
aggregation, duplicate suppression and runner performance.

## Quick start

Install Java 17, Python 3.10+ and Docker Desktop/Engine for Kafka.
The checked-in Gradle wrapper pins 8.14.3 and its distribution checksum.

```sh
./gradlew check
./gradlew run --args="--mode=batch"
./gradlew installDist
python scripts/benchmark.py --size 100 1000 --runner DirectRunner
```

On Windows use PowerShell, replace ./gradlew with .\gradlew.bat and
set JAVA_HOME to the Java 17 installation.
The offline fixture is synthetic and contains four taxi-shaped records. Expected
zone 10: 2 trips, 3000 cents, 900000 ms average. Zone 20: 2 trips, 6000
cents, 450000 ms average.

## Real data

```sh
python -m pip install pyarrow==21.0.0
python scripts/prepare_dataset.py --month 2025-01 --limit 10000
./gradlew run --args="--mode=batch --input=data/downloads/trips.csv"
```

Source: [NYC TLC trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
The script converts parquet to validated canonical headerless CSV with
ID, pickup epoch ms, dropoff epoch ms, pickup zone, total cents.

## Streaming

```sh
docker compose up -d --wait
./gradlew brokerTest
./gradlew run --args="--mode=stream --streaming=true --topic=trips"
```

In another terminal:

```sh
./gradlew replay --args="data/fixture.csv localhost:29092 trips 100 20 42 0.1 0.1"
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic trips-metrics --from-beginning
```

Switch to `--mode=stateful` and a fresh topic for dedup and anomaly experiments.
Stop streaming with Ctrl+C. For a finite replay on a fresh topic use
`--maxRecords=100 --fromBeginning=true` after producing 100 messages.
This is also how the broker integration suite verifies stateful outputs.
Configure window, lateness, trigger count and anomaly
threshold using `--windowSeconds`, `--latenessSeconds`, `--earlyCount`, and
`--anomalyCents`. Each metric row includes window start, zone, count, cents,
average duration ms, pane timing and pane index. Kafka outputs are append-only
pane revisions. Inspect the dead and anomalies topics as appropriate.

## Runner experiments

```sh
./gradlew -PallRunners installDist
python scripts/benchmark.py --runner DirectRunner PrismRunner FlinkRunner --size 100 1000
```

See [runner capabilities](docs/RUNNER_CAPABILITIES.md), [architecture](docs/ARCHITECTURE.md),
[methodology](docs/BENCHMARK_METHODOLOGY.md), [results](docs/EXPERIMENT_RESULTS.md),
[limitations](docs/LIMITATIONS.md), [decisions](docs/DESIGN_DECISIONS.md),
[learning guide](docs/LEARNING_GUIDE.md), and the latest upgrade summaries in
[ARCHITECTURE.md](ARCHITECTURE.md), [BENCHMARKS.md](BENCHMARKS.md), and
[INTERVIEW_PREPARATION.md](INTERVIEW_PREPARATION.md).

AI assistance generated and reviewed substantial portions of this repository.
Before publishing, personally reproduce the tests, inspect each transform,
verify runner results, investigate data quality and explain the state and
watermark behavior.

## Local experiment summary

Seven transform tests and two real Kafka integration tests passed. The offline batch demo matched both expected
zones, and all six DirectRunner smoke runs using real taxi records matched
the independent oracle. Median measured throughput was 4.56 records/s for
100 rows and 94.63 records/s for 1,000 rows. These smoke measurements were
affected by concurrent test/build activity.

[Experiment results](docs/EXPERIMENT_RESULTS.md) and
[benchmark chart](results/direct-smoke/report.html).

The same 100-record workload was then run three times each on DirectRunner
and Flink. All six outputs matched the oracle. Median throughput was
21.91 and 8.54 records/s respectively. Prism was blocked by Windows
Application Control (error 4551), despite a checksum-verified official binary.

[Cross-runner results and chart](results/runner-comparison/report.html).

For finite Kafka performance experiments (with the broker running):

```sh
./gradlew installDist
python scripts/stream_benchmark.py --input data/downloads/trips.csv --count 20 --config 20:5 100:10
```

The command compares target producer rates and fixed window sizes, validates
all distinct audited records and aggregate outputs and emits CSV/JSON with
producer-to-audit-observation p50, p95 and p99 latencies. The finite workload
includes runner warm-up and source batching.

All six finite Kafka performance experiments verified their audit IDs and
window totals. The median per-run p95 audit observation latency was 12.56 s
for the 20 events/s, 5-second configuration and 14.82 s for the 100 events/s,
10-second configuration. These include cold startup and finite source batching.

[Finite Kafka latency report](results/stream-smoke/report.html).
