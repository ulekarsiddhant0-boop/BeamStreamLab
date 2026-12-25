package lab.beam;

import org.apache.beam.sdk.coders.SerializableCoder;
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
            @ProcessElement
            public void process(ProcessContext context) {
                try {
                    context.output(Trip.parse(context.element()));
                } catch (IllegalArgumentException error) {
                    context.output(DEAD, error.getMessage() + "\t" + context.element());
                }
            }
        }).withOutputTags(VALID, TupleTagList.of(DEAD)));
        result.get(VALID).setCoder(SerializableCoder.of(Trip.class));
        return result;
    }
}
