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
| Bounded taxi analytics (Linux CI, 100 rows × 3) | 3/3 verified (`69.93 rec/s`, `1,430 ms`, `265.8 MiB`) | 3/3 verified (`26.79 rec/s`, `3,733 ms`, `413.3 MiB`) | 3/3 verified (`16.93 rec/s`, `5,907 ms`, `920.6 MiB`) |
| Cross-runner sorted CSV parity (Linux CI) | Passed (`ON_TIME`, `METRIC_valid_trips=4`) | Passed (`UNKNOWN`, `METRIC_valid_trips=4`) | Passed (`ON_TIME`, `METRIC_valid_trips=4`) |
| `TestStream` late panes, parity & keyed timers | Tests passed (14/14) | Not executed | Not executed |
| Real Kafka finite stateful pipeline | Integration passed (CI & prior local) | Not executed | Not executed |
| Finite Kafka audit latency | 6 verified runs | Not executed | Not executed |

## Observed Runner Semantic Difference (`PaneInfo.Timing`)

During Linux CI verification of bounded batch mode (`--mode=batch --windowSeconds=60`, default trigger), our parity harness discovered a genuine runner difference:

- **`DirectRunner`:** emits `PaneInfo.Timing.ON_TIME` (`pane_index=0`)
- **`FlinkRunner` (1.20 batch):** emits `PaneInfo.Timing.UNKNOWN` (`pane_index=0`) because Flink's bounded batch translator uses `PaneInfo.NO_FIRING` on the default trigger
- **`PrismRunner` (portable Fn API):** emits `PaneInfo.Timing.ON_TIME` (`pane_index=0`)

All aggregate columns (`window_start,zone,count,cents,avg_duration_ms`) and Beam `Metrics` counters (`METRIC_valid_trips=4`) match identically across all three runners. `scripts/check_parity.py` verifies semantic aggregate parity by default while logging each runner's observed pane timing (`--strict-pane` enforces identical timing metadata).

See [experiment results](EXPERIMENT_RESULTS.md) and [BENCHMARKS.md](../BENCHMARKS.md).
