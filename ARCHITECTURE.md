# Architecture — BeamStreamLab

BeamStreamLab implements Apache Beam's **Unified Model** (*What / Where / When / How*) across both bounded batch and unbounded Kafka 4.0 streams in Java 17 (Beam `2.78.0`).

```mermaid
flowchart LR
    SRC["Kafka 4.0 KRaft / CSV"] --> VAL["Validate (TupleTag)"]
    VAL -->|DEAD| DLQ["Dead-letter topic / file"]
    VAL -->|VALID TripCoder| MODE{"mode"}
    MODE -->|"stateful"| DEDUP["Deduplicate\nValueState + Event-Time Timer"]
    DEDUP --> ANOM["Anomalies filter"]
    MODE -->|"stream / batch"| WIN["FixedWindows + Watermark\nEarly/Late Accumulating Panes"]
    DEDUP --> WIN
    WIN --> AGG["WindowMetrics\nCombine.perKey + TotalsCoder + addExact"]
    AGG --> SINK["Kafka metrics / CSV output"]
```

## Key Upgrades

- **Batch/Stream event-time parity (`Main.batchMetrics`):** Batch mode now attaches pickup event-time timestamps (`WithTimestamps`) and `FixedWindows`, matching stream mode's window keys and aggregates on identical fixtures. (`--batchGlobal=true` preserves legacy global-window mode.)
- **Deterministic compact coders (`TripCoder`, `TotalsCoder`):** Replaced reflection-heavy `SerializableCoder` across `Validate`, `Deduplicate`, and `WindowMetrics` with explicit `VarInt`/`VarLong`/`StringUtf8` binary coders (`verifyDeterministic()` safe).
- **Checked aggregation arithmetic (`WindowMetrics.Totals.plus`):** Uses `Math.addExact` to fail loudly instead of silently wrapping `long` totals.
- **Steady-state latency separation & pane tracking (`StreamBenchmark`):** Supports optional `stateful` mode, tracks window revisions by `paneIndex` rather than blindly overwriting, and reports post-warmup steady-state p50/p95/p99 separately from cold-start end-to-end latency.
