# Runner capabilities

Consult the [Beam capability matrix](https://beam.apache.org/documentation/runners/capability-matrix/)
before selecting a workload. The local benchmark uses bounded TextIO,
validation, per-key combine and TextIO sinks, avoiding runner-specific
streaming semantics. Java DirectRunner is the default. Prism and Flink
are optional runtime dependencies. Prism may need its local binary and
a supported SDK harness environment. Flink 1.20 is supported by Beam 2.70+
according to the official runner documentation.

- [Direct Runner](https://beam.apache.org/documentation/runners/direct/)
- [Prism Runner](https://beam.apache.org/documentation/runners/prism/)
- [Flink Runner](https://beam.apache.org/documentation/runners/flink/)
- [Beam Java SDK](https://beam.apache.org/documentation/sdks/java/)

State, timers and Kafka streaming must be verified individually for each
runner before any performance or recovery claim.

## Observed runner status

| Workload | DirectRunner | Flink 1.20 | Prism |
|---|---|---|---|
| Bounded taxi analytics | 9 verified smoke runs across two experiments | 3 verified runs | Blocked by Windows Application Control |
| TestStream late panes and keyed timers | Tests passed | Not executed | Not executed |
| Real Kafka finite stateful pipeline | Integration passed | Not executed | Not executed |
| Finite Kafka audit latency | 6 verified runs | Not executed | Not executed |

The Prism release binary was available and verified; Windows policy denied
execution with error 4551. See [experiment results](EXPERIMENT_RESULTS.md).
