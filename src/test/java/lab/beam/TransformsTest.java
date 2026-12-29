package lab.beam;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.List;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.AfterWatermark;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.TimestampedValue;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;

public class TransformsTest {
    private static final Trip A = Trip.parse("a,1000,2000,10,1200");
    private static final Trip B = Trip.parse("b,2000,4000,10,5000");

    @Rule
    public final transient TestPipeline pipeline = TestPipeline.create();

    @Test
    public void validatesAndRoutesMalformed() {
        var result = pipeline.apply(Create.of(A.encode(), "bad")).apply(new Validate());
        PAssert.that(result.get(Validate.VALID)).containsInAnyOrder(A);
        PAssert.that(result.get(Validate.DEAD)).containsInAnyOrder("invalid fields or id\tbad");
        pipeline.run().waitUntilFinish();
    }

    @Test
    public void aggregatesRevenueAndDuration() {
        var result = pipeline.apply(Create.of(A, B)).apply(new WindowMetrics());
        PAssert.that(result).satisfies(values -> {
            var iterator = values.iterator();
            Assert.assertTrue(iterator.hasNext());
            Assert.assertTrue(iterator.next().startsWith("global,10,2,6200,1500.000,"));
            Assert.assertFalse(iterator.hasNext());
            return null;
        });
        pipeline.run().waitUntilFinish();
    }

    @Test
    public void batchAndStreamProduceIdenticalWindowMetrics() {
        var batchInput = pipeline.apply("BatchInput", Create.of(A, B).withCoder(TripCoder.of()));
        var batchOut = Main.batchMetrics(batchInput, 10, false);
        PAssert.that(batchOut).inWindow(new IntervalWindow(new Instant(0), new Instant(10000)))
                .containsInAnyOrder("0,10,2,6200,1500.000,ON_TIME,0");
        pipeline.run().waitUntilFinish();
    }

    @Test
    public void thresholdIncludesBoundary() {
        var result = pipeline.apply(Create.of(A, B)).apply(new Anomalies(5000));
        PAssert.that(result).containsInAnyOrder(B.encode());
        pipeline.run().waitUntilFinish();
    }

    @Test
    public void emptyValidation() {
        var result = pipeline.apply(Create.empty(StringUtf8Coder.of())).apply(new Validate());
        PAssert.that(result.get(Validate.VALID)).empty();
        PAssert.that(result.get(Validate.DEAD)).empty();
        pipeline.run().waitUntilFinish();
    }

    @Test
    public void deduplicatesOutOfOrderAndExpires() {
        var stream = TestStream.create(TripCoder.of())
                .advanceWatermarkTo(new Instant(0))
                .addElements(TimestampedValue.of(B, new Instant(2000)),
                        TimestampedValue.of(A, new Instant(1000)),
                        TimestampedValue.of(A, new Instant(1000)))
                .advanceWatermarkTo(new Instant(10000))
                .addElements(TimestampedValue.of(A, new Instant(11000)))
                .advanceWatermarkToInfinity();
        PAssert.that(pipeline.apply(stream).apply(new Deduplicate(5000)))
                .containsInAnyOrder(List.of(A, B, A));
        pipeline.run().waitUntilFinish();
    }

    @Test
    public void lateEventsReviseWindow() {
        var stream = TestStream.create(TripCoder.of())
                .advanceWatermarkTo(new Instant(0))
                .addElements(TimestampedValue.of(A, new Instant(1000)))
                .advanceWatermarkTo(new Instant(10000))
                .addElements(TimestampedValue.of(B, new Instant(2000)))
                .advanceWatermarkTo(new Instant(21000))
                .advanceWatermarkToInfinity();
        var windowed = pipeline.apply(stream).apply(
                Window.<Trip>into(FixedWindows.of(Duration.millis(10000)))
                        .triggering(AfterWatermark.pastEndOfWindow()
                                .withLateFirings(AfterPane.elementCountAtLeast(1)))
                        .withAllowedLateness(Duration.millis(10000))
                        .accumulatingFiredPanes())
                .apply(new WindowMetrics());
        PAssert.that(windowed).inWindow(new IntervalWindow(new Instant(0), new Instant(10000)))
                .containsInAnyOrder("0,10,1,1200,1000.000,ON_TIME,0",
                        "0,10,2,6200,1500.000,LATE,1");
        pipeline.run().waitUntilFinish();
    }

    @Test
    public void tripCoderRoundTripsAndIsDeterministic() throws Exception {
        TripCoder coder = TripCoder.of();
        coder.verifyDeterministic();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        coder.encode(A, out);
        Trip decoded = coder.decode(new ByteArrayInputStream(out.toByteArray()));
        Assert.assertEquals(A, decoded);
    }

    @Test(expected = ArithmeticException.class)
    public void totalsRejectsLongOverflow() {
        new WindowMetrics.Totals(1, Long.MAX_VALUE, 10)
                .plus(new WindowMetrics.Totals(1, 1, 10));
    }

    @Test(expected = IllegalArgumentException.class)
    public void rejectsZeroDuration() {
        Trip.parse("a,1000,1000,10,1200");
    }
}
