# Architecture

BeamStreamLab implements Apache Beam's **Unified Model** (*What / Where / When / How*) across both bounded batch CSV inputs and unbounded Kafka 4.0 KRaft streams in Java 17 (`org.apache.beam` `2.78.0`).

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

## Unified Model Mapping

| Dimension | Question | Implementation |
|---|---|---|
| **What** | What results are computed? | Per-zone trip count, total cents, and mean duration via associative `Combine.BinaryCombineFn<Totals>` with `Math.addExact`. |
| **Where** | Where in event time? | `FixedWindows` keyed on pickup timestamp (`trip.pickup()`) in both batch (`WithTimestamps`) and Kafka stream (`createTime`) modes. `--batchGlobal=true` opts into global windowing. |
| **When** | When are results emitted? | `AfterWatermark.pastEndOfWindow()` with configurable early count firings (`--earlyCount`), late firings (count 1), and `--allowedLateness`. |
| **How** | How do revisions relate? | `accumulatingFiredPanes()`, exposing revised pane totals tagged with `PaneInfo.Timing` and `paneIndex`. |

## Key Engineering Choices

- **Deterministic compact coders (`TripCoder`, `TotalsCoder`):** Replace reflection-heavy `SerializableCoder` across `Validate`, `Deduplicate`, and `WindowMetrics` with explicit `VarInt`/`VarLong`/`StringUtf8` binary coders (`verifyDeterministic()` safe for Fn API portability).
- **Stateful dedup with bounded retention (`Deduplicate`):** Global-window per-ID `ValueState<Boolean>` paired with a `TimeDomain.EVENT_TIME` expiry timer so state cannot grow unboundedly on infinite streams.
- **Beam `Metrics` observability:** Counters (`valid_trips`, `dead_letter_trips`, `unique_trips`, `duplicate_trips`, `expired_keys`, `anomaly_trips`) emitted inside `DoFn`s and queried after pipeline completion in `Main`.
- **Checked arithmetic (`WindowMetrics.Totals.plus`):** Uses `Math.addExact` to fail loudly instead of silently wrapping `long` sums.
- **Independent correctness oracle & parity checks:** `scripts/benchmark.py` checks both `(window_key, zone)` totals and empty dead-letter output; `scripts/check_parity.py` asserts sorted CSV equality across `DirectRunner`, `FlinkRunner`, and `PrismRunner`.
- **Steady-state latency separation (`StreamBenchmark`):** Supports `stream` and `stateful` modes (verifying anomalies in stateful mode), tracks window revisions by `paneIndex`, drains late-arriving Kafka messages after pipeline completion, and reports post-warmup steady-state p50/p95/p99 separately from cold-start latency.

See the [Beam programming guide](https://beam.apache.org/documentation/programming-guide/).
