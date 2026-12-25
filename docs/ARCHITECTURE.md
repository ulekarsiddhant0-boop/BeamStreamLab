# Architecture

```mermaid
flowchart LR
  TLC[NYC TLC parquet] --> CSV[Canonical CSV]
  CSV --> Batch[Beam batch]
  CSV --> Replay[Rate-controlled replay]
  Replay --> Kafka[Kafka trips]
  Kafka --> Validate[Validate]
  Validate --> Dead[Kafka dead-letter]
  Validate --> Stream[Fixed windows]
  Validate --> Dedup[Keyed state and expiry timer]
  Dedup --> Anomaly[Threshold detection]
  Dedup --> Stream
  Stream --> Combine[Zone metrics and panes]
  Combine --> Sink[Kafka metrics]
  Batch --> Files[CSV metrics and dead-letter]
```

The producer preserves canonical event time in Kafka create-time; historical
trips are shifted to a replay anchor while preserving trip duration. The
batch source uses TextIO. The streaming source uses KafkaIO with create-time
watermark estimation. Validation returns tagged collections. Stateful dedup
uses a global-window key per event ID and an event-time expiry timer.

See the [Beam programming guide](https://beam.apache.org/documentation/programming-guide/).
