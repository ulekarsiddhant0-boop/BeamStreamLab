# Benchmark methodology

The repeatable bounded workload samples the same canonical records with a
seeded generator for every runner. The independent Python oracle compares
zone keys, trip counts, total cents and average duration before accepting a run.
Each configuration requires at least three repetitions. Reported run time
includes pipeline startup and completion inside run/wait; wall time also
includes process and graph setup/teardown. Throughput is input records per
run-second. This is a bounded end-to-end workload, so per-event streaming
latency and worker memory are not measured. The script emits logs, raw CSV,
JSON and a browser-readable bar chart. The current launcher limits the Java
VM to two active processors and 768 MiB heap across all runners. Optional
psutil sampling reports peak observed process-tree RSS every 100 ms; remote
workers and unrelated processes are excluded. Failed runs are retained and excluded
from charts. Use a fresh output directory when preserving an experiment.

For Kafka experiments vary rate, window, lateness and duplicate probability
on fresh topics; compare latest panes by zone/window against a deterministic
input ledger before interpreting throughput. A broker timestamp alone does
not establish latency for each aggregate.


## Finite Kafka latency workload

```sh
docker compose up -d --wait
./gradlew installDist
python scripts/stream_benchmark.py --input data/downloads/trips.csv --count 20 --config 20:5 100:10
```

Each configuration is target events per second and fixed window seconds.
The stream harness starts a finite KafkaIO read of the exact record count,
replays seeded samples of real trips using current event timestamps, and
measures the elapsed monotonic-clock time between producer send and consumer
observation of the matching audited valid event. Concurrent consumer polling
and an independent oracle verify every distinct audit ID and all zone/window
count, revenue and duration aggregates. The nearest-rank p50/p95/p99 latency
includes runner warm-up and finite source batching. This measures the
validation-to-audit output path rather than the final aggregate pane latency.
Producer elapsed time, finite pipeline wall time, observed record throughput
and optional local process-tree RSS are reported separately. Each configuration
uses fresh broker topics, which the harness removes after the run.
