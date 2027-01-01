package lab.beam;

import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;

public final class Anomalies extends PTransform<PCollection<Trip>, PCollection<String>> {
    private final long threshold;

    public Anomalies(long threshold) {
        if (threshold < 0) {
            throw new IllegalArgumentException("negative threshold");
        }
        this.threshold = threshold;
    }

    @Override
    public PCollection<String> expand(PCollection<Trip> input) {
        return input.apply(ParDo.of(new DoFn<Trip, String>() {
            private final Counter anomalyTrips = Metrics.counter(Anomalies.class, "anomaly_trips");

            @ProcessElement
            public void process(@Element Trip trip, OutputReceiver<String> out) {
                if (trip.cents() >= threshold) {
                    anomalyTrips.inc();
                    out.output(trip.encode());
                }
            }
        }));
    }
}
