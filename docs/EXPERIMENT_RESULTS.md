# Experiment results

## Local verification, 2026-12-25

Windows 11 build 26300, Intel64 Family 6 Model 154, 8 logical processors,
8,259,358,720 bytes physical RAM, Java 17.0.21.1, Gradle 8.14.3, Beam 2.78.0.

- Gradle check passed (7 tests, 0 failures), including malformed records,
  empty validation, zero-duration bounds, anomaly threshold, aggregate totals,
  out-of-order deduplication with timer expiry, and late pane revisions.
- Batch fixture produced the exact two expected geographic aggregates.
  See [raw output](../results/fixture-demo.csv).
- Downloaded the official TLC January 2025 yellow taxi parquet file and
  prepared 1,000 accepted rows. Canonical CSV SHA-256:
  A93925249ACED5F3CAF565018B1AEC507DD24D70F0AF1777EF086A2A866B75.

## DirectRunner bounded smoke benchmark

Seed 42; sampled real TLC rows with replacement; three repetitions per size.
All six outputs independently matched counts, revenue and mean duration.

| Input records | Run times (ms) | Median throughput (records/s) |
|---:|---|---:|
| 100 | 21911, 57633, 5925 | 4.56 |
| 1000 | 13882, 9444, 10567 | 94.63 |

[Raw CSV](../results/direct-smoke/results.csv) |
[JSON](../results/direct-smoke/results.json) |
[Chart](../results/direct-smoke/report.html).

This first smoke experiment overlapped with build/test activity, producing
substantial startup variation. Treat the values as functional measurements,
not a controlled performance comparison. RSS was not sampled in this initial
run; the current script can collect local peak RSS with psutil installed.
Per-event latency and distributed recovery require further experiments.

## Kafka integration

Docker Desktop was initially stopped. After startup, the local Kafka 4.0.0
container reached its healthy state. Both broker tests passed:

- Kafka producer-consumer round trip, followed by bounded Beam KafkaIO read
  and validation.
- Finite stateful pipeline: four Kafka messages (two copies of A, B, and
  malformed input). Output was verified as two distinct valid trips, 6000
  cents and mean duration 1500 ms; the malformed record reached dead-letter
  and the 5000-cent trip reached anomalies.

The project broker was shut down after tests. Unbounded long-running
traffic, sustained burst saturation, aggregate pane latency and automated
restart recovery remain open experiments.

## Cross-runner bounded comparison

The second experiment used the same 100-record workload, seed 42, three
repetitions per runner, Java active processor count 2 and maximum heap 768 MiB.
Flink used an embedded local cluster with parallelism 2. All DirectRunner and
Flink outputs matched the oracle.

| Runner | Verified | Median records/s | Median run ms | Median wall ms | Median local peak RSS MiB |
|---|---:|---:|---:|---:|---:|
| DirectRunner | 3/3 | 21.91 | 4564 | 16436 | 236.1 |
| Flink 1.20 | 3/3 | 8.54 | 11709 | 20044 | 428.8 |
| Prism | 0/3 | unavailable | unavailable | unavailable | unavailable |

[Combined chart](../results/runner-comparison/report.html) |
[CSV](../results/runner-comparison/results.csv) |
[JSON](../results/runner-comparison/results.json).

The [official Beam 2.78.0 Windows Prism release](https://github.com/apache/beam/releases/tag/v2.78.0)
archive downloaded successfully and its published SHA-512 matched. Each
Prism attempt failed launching the verified executable: CreateProcess
error 4551, "An Application Control policy has blocked this file."
No Prism measurements were accepted. The policy was respected.

This is a smoke benchmark with substantial fixed initialization overhead,
not a production throughput ranking. Local RSS includes the Java process and
observed child processes. The bounded comparison does not measure remote worker memory or streaming
latency. The separate finite Kafka experiments below measure the audit
observation path.

## Finite Kafka performance and replay

Six DirectRunner runs against the real Kafka broker used 20 seeded real TLC
records per repetition, two rate/window configurations, and verified every
distinct audit ID and all window aggregates. Values below are medians of the
three individual run statistics.

| Target producer events/s | Window (s) | Verified | p50 ms | p95 ms | p99 ms | Observed records/s | Peak RSS MiB |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 20 | 5 | 3/3 | 12308.4 | 12561.1 | 15677.2 | 1.21 | 324.9 |
| 100 | 10 | 3/3 | 14691.1 | 14816.7 | 15020.4 | 1.26 | 336.5 |

Median producer elapsed time was 1149 ms and 484 ms respectively, illustrating
that synchronous broker acknowledgements and start-up affect the achievable
rate. The latency is from producer send to observation of accepted event in the
audit Kafka topic, including finite-source buffering and runner warm-up. It
does not measure the aggregate pane's emission latency. Window sizes and
target rates vary together, so this smoke experiment cannot isolate either
factor's effect.

[Stream chart](../results/stream-smoke/report.html) |
[Raw CSV](../results/stream-smoke/results.csv) |
[JSON](../results/stream-smoke/results.json).

The Replay CLI was separately tested with 10 sends, target rate 100, seed 42,
duplicate probability 1, jitter and late delay zero. Kafka reported ten
acknowledged records, and the consumer observed ten copies of one identical
payload and ID. The project broker was stopped after testing.
