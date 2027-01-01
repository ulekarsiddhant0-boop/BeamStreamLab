package lab.beam;

import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;

public final class Validate extends PTransform<PCollection<String>, PCollectionTuple> {
    public static final TupleTag<Trip> VALID = new TupleTag<Trip>() {};
    public static final TupleTag<String> DEAD = new TupleTag<String>() {};

    @Override
    public PCollectionTuple expand(PCollection<String> input) {
        PCollectionTuple result = input.apply(ParDo.of(new DoFn<String, Trip>() {
            private final Counter validTrips = Metrics.counter(Validate.class, "valid_trips");
            private final Counter deadLetterTrips = Metrics.counter(Validate.class, "dead_letter_trips");

            @ProcessElement
            public void process(ProcessContext context) {
                try {
                    Trip trip = Trip.parse(context.element());
                    validTrips.inc();
                    context.output(trip);
                } catch (IllegalArgumentException error) {
                    deadLetterTrips.inc();
                    context.output(DEAD, error.getMessage() + "\t" + context.element());
                }
            }
        }).withOutputTags(VALID, TupleTagList.of(DEAD)));
        result.get(VALID).setCoder(TripCoder.of());
        result.get(DEAD).setCoder(StringUtf8Coder.of());
        return result;
    }
}
