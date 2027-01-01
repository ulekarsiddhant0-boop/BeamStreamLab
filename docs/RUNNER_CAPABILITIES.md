# Runner capabilities

Consult the [Beam capability matrix](https://beam.apache.org/documentation/runners/capability-matrix/)
before selecting a workload. The local benchmark uses bounded TextIO,
validation, event-time `FixedWindows`, per-key combine, and TextIO sinks,
avoiding runner-specific streaming semantics. Java DirectRunner is the
default. Prism and Flink are optional runtime dependencies (`-PallRunners`).
Prism requires `com.github.jbellis:jamm:0.4.0` on the runtime classpath for
`Caches.<clinit>` under Beam `2.78.0`. Flink 1.20 is supported by Beam 2.70+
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
| Bounded taxi analytics (Windows) | 9 verified smoke runs across two experiments | 3 verified runs | Blocked by Windows Application Control (4551) |
| Bounded taxi analytics (Linux CI) | Passed | Passed | Passed |
| Cross-runner sorted CSV parity (Linux CI) | Automated in `ci.yml` | Automated in `ci.yml` | Automated in `ci.yml` |
| `TestStream` late panes, parity & keyed timers | Tests passed | Not executed | Not executed |
| Real Kafka finite stateful pipeline | Integration passed | Not executed | Not executed |
| Finite Kafka audit latency | 6 verified runs | Not executed | Not executed |

See [experiment results](EXPERIMENT_RESULTS.md) and [BENCHMARKS.md](../BENCHMARKS.md).
