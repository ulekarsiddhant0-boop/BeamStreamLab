# Interview & GSoC 2027 Preparation — BeamStreamLab

## Strategic Link to Upstream Apache Beam Work
- **PR `apache/beam #42358` (Ready for Review):** Java `CombineWithContext` example & tests showing side inputs inside `CombineFnWithContext` — pairs directly with `WindowMetrics`'s `BinaryCombineFn` here.
- **Branch `fix/39634-unbounded-checkpoint-finalization` (in progress locally):** Kafka Streams runner checkpoint finalization testing — directly informs how `BeamStreamLab` evaluates watermark/checkpoint recovery semantics.

## Core Apache Beam Concepts You Must Explain Cold
1. **The Unified Model:** *What* (`Combine.perKey`), *Where* (`FixedWindows`), *When* (`AfterWatermark` + early/late triggers), *How* (`accumulatingFiredPanes` vs `discardingFiredPanes`).
2. **Why `CustomCoder` beats `SerializableCoder`:** Java serialization emits class descriptors and uses reflection per element; `TripCoder`/`TotalsCoder` encode compact varints deterministically with zero reflection, critical for shuffle/state performance and portability across Beam's Fn API.
3. **Stateful `DoFn` + Event-Time Timers (`Deduplicate.java`):** Why `ValueState` without an expiry timer leaks unbounded state on infinite streams, and why duplicates arriving *after* the watermark passes `retentionMillis` can re-emit.
4. **Why `PrismRunner` matters:** Beam's modern portable Go/Docker reference runner executes pipelines over the Fn API (the same protocol used by Dataflow/Flink portable runners), exposing serialization/coder bugs that `DirectRunner` sometimes masks.
5. **Known gaps to state honestly:** Single-node plaintext Kafka (no transactional exactly-once sink), no automated restart/checkpoint recovery test yet, small fixture smoke sizes.
