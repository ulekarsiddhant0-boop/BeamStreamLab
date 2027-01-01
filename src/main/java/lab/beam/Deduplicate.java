package lab.beam;

import org.apache.beam.sdk.coders.BooleanCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.Timer;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.state.TimerSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;

public final class Deduplicate extends PTransform<PCollection<Trip>, PCollection<Trip>> {
    private final long retentionMillis;

    public Deduplicate(long retentionMillis) {
        if (retentionMillis < 1) {
            throw new IllegalArgumentException("retention must be positive");
        }
        this.retentionMillis = retentionMillis;
    }

    @Override
    public PCollection<Trip> expand(PCollection<Trip> input) {
        return input.apply("ID", ParDo.of(new DoFn<Trip, KV<String, Trip>>() {
            @ProcessElement
            public void process(@Element Trip trip, OutputReceiver<KV<String, Trip>> out) {
                out.output(KV.of(trip.id(), trip));
            }
        })).setCoder(KvCoder.of(StringUtf8Coder.of(), TripCoder.of()))
                .apply("Remember", ParDo.of(new Remember(retentionMillis)))
                .setCoder(TripCoder.of());
    }

    static final class Remember extends DoFn<KV<String, Trip>, Trip> {
        private final Counter uniqueTrips = Metrics.counter(Deduplicate.class, "unique_trips");
        private final Counter duplicateTrips = Metrics.counter(Deduplicate.class, "duplicate_trips");
        private final Counter expiredKeys = Metrics.counter(Deduplicate.class, "expired_keys");
        @StateId("seen")
        private final StateSpec<ValueState<Boolean>> seen = StateSpecs.value(BooleanCoder.of());
        @TimerId("expiry")
        private final TimerSpec expiry = TimerSpecs.timer(TimeDomain.EVENT_TIME);
        private final long retention;

        Remember(long retention) {
            this.retention = retention;
        }

        @ProcessElement
        public void process(ProcessContext context, @StateId("seen") ValueState<Boolean> state,
                            @TimerId("expiry") Timer timer, BoundedWindow window) {
            if (Boolean.TRUE.equals(state.read())) {
                duplicateTrips.inc();
                return;
            }
            state.write(true);
            uniqueTrips.inc();
            timer.set(org.joda.time.Instant.ofEpochMilli(
                    Math.min(window.maxTimestamp().getMillis(),
                            context.timestamp().plus(Duration.millis(retention)).getMillis())));
            context.output(context.element().getValue());
        }

        @OnTimer("expiry")
        public void expire(@StateId("seen") ValueState<Boolean> state) {
            expiredKeys.inc();
            state.clear();
        }
    }
}
