# Design decisions

- Integer cents and duration sums avoid accumulating floating point error.
- A binary associative combine allows parallel partial aggregation by zone.
- A tagged dead-letter output retains malformed raw records and a reason.
- Event IDs scope deduplication; expiry bounds retention according to
  watermark progress, and duplicates after expiry may be admitted.
- Accumulating panes expose revisions to previously emitted aggregates.
- Replay uses acknowledged Kafka sends and a seeded random generator.
- The benchmark checks correctness independently before reporting throughput.
