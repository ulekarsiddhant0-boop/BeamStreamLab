# Limitations

- The local fixture is synthetic; real data download requires network access.
- NYC taxi local timestamps are interpreted as UTC for simple reproducibility;
  use timezone-aware normalization for production analysis.
- Local Kafka is single-node and has no verified recovery guarantee.
- Kafka create-time watermark behavior depends on partition activity and
  runner behavior. Delayed replay does not guarantee an element is late
  relative to the actual watermark.
- Deduplication expiry depends on event time; duplicates after retention
  can be counted again. Output is not verified exactly-once.
- Synchronous producer acknowledgements can cap achievable event rate.
- Bounded benchmarks do not establish steady-state streaming latency or recovery.
- The 100-record comparison has substantial startup overhead. Results do not
  establish production scale performance.
- Prism could not launch under the machine's Application Control policy.
- Finite Kafka integration verifies the stateful output contract for a small
  workload. Finite Kafka tests verify two rate/window configurations and
  measure producer-to-audit-observation percentiles. Sustained saturation,
  per-window aggregate emission latency, independent rate and window effects
  and restart recovery still need experiments.
