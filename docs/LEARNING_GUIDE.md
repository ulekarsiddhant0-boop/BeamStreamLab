# Learning guide

1. Read Trip and Validate. Explain why invalid records go to a tagged output
   and why money is stored in integer cents.
2. Trace Main batch mode into WindowMetrics. Explain why a combine can
   merge partial sums in arbitrary order.
3. Trace KafkaIO in Main. Distinguish event time from arrival/processing time,
   and explain why watermarks are estimates of completeness.
4. Explain fixed windows, early count triggers, on-time and late panes,
   accumulating results, and allowed lateness.
5. Read Deduplicate. Explain why Beam state requires a key, how state is
   scoped to a window, and when the event-time timer clears the flag.
6. Read Replay and vary late/duplicate probability. Explain why event ID
   must remain identical for duplicate detection and why a delayed record
   may still arrive before a watermark passes its window.
7. Read TransformsTest and the benchmark oracle. Reproduce expected zone
   metrics by hand. Compare results and understand each runner's restrictions.

Official references: [Beam programming guide](https://beam.apache.org/documentation/programming-guide/),
[Testing pipelines](https://beam.apache.org/documentation/pipelines/test-your-pipeline/).
