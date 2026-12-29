package lab.beam;

import java.io.Serializable;
import java.util.Locale;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;

public final class WindowMetrics extends PTransform<PCollection<Trip>, PCollection<String>> {
    public record Totals(long count, long cents, long duration) implements Serializable {
        Totals plus(Totals other) {
            return new Totals(
                    Math.addExact(count, other.count),
                    Math.addExact(cents, other.cents),
                    Math.addExact(duration, other.duration));
        }
    }

    @Override
    public PCollection<String> expand(PCollection<Trip> input) {
        return input.apply("Zone", ParDo.of(new DoFn<Trip, KV<Integer, Totals>>() {
            @ProcessElement
            public void process(@Element Trip trip, OutputReceiver<KV<Integer, Totals>> out) {
                out.output(KV.of(trip.zone(),
                        new Totals(1, trip.cents(), trip.dropoff() - trip.pickup())));
            }
        })).setCoder(KvCoder.of(VarIntCoder.of(), TotalsCoder.of()))
                .apply("Aggregate", Combine.perKey(new Combine.BinaryCombineFn<Totals>() {
                    @Override
                    public Totals apply(Totals a, Totals b) {
                        return a.plus(b);
                    }

                    @Override
                    public Totals identity() {
                        return new Totals(0, 0, 0);
                    }
                }))
                .apply("Format", ParDo.of(new DoFn<KV<Integer, Totals>, String>() {
                    @ProcessElement
                    public void process(@Element KV<Integer, Totals> value, BoundedWindow window,
                                        PaneInfo pane, OutputReceiver<String> out) {
                        Totals t = value.getValue();
                        String start = window instanceof IntervalWindow interval
                                ? Long.toString(interval.start().getMillis()) : "global";
                        out.output(String.format(Locale.ROOT, "%s,%d,%d,%d,%.3f,%s,%d",
                                start, value.getKey(), t.count(), t.cents(),
                                (double) t.duration() / t.count(), pane.getTiming(), pane.getIndex()));
                    }
                }));
    }
}
