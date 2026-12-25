# Progress

- M1: Local Git repository initialized; Java 17, Gradle 8.14.3 and Beam 2.78.0 pinned.
- M2: Official NYC TLC parquet downloaded and 1,000 canonical trip records prepared. Offline batch demo verified.
- M3-M4: Kafka replay, streaming and stateful modes, reusable transforms, seven transform tests and two live broker integration tests passed. Replay CLI confirmed ten duplicate sends.
- M5-M6: DirectRunner and Flink bounded benchmarks verified; raw CSV/JSON, memory samples and charts saved. Prism attempted three times and blocked by Windows Application Control (4551). Six finite Kafka rate/window experiments verified with audit latency percentiles.
- M7: CI, documentation, local Git commits and final verification. Sustained streaming and restart recovery experiments remain documented in LIMITATIONS.md.
