package lab.beam;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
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

        var stream = TestStream.create(TripCoder.of())
                .advanceWatermarkTo(new Instant(0))
                .addElements(TimestampedValue.of(A, new Instant(A.pickup())),
                        TimestampedValue.of(B, new Instant(B.pickup())))
                .advanceWatermarkToInfinity();
        var streamOut = pipeline.apply("StreamInput", stream)
                .apply("StreamFixedWindows", Window.<Trip>into(FixedWindows.of(Duration.standardSeconds(10)))
                        .triggering(AfterWatermark.pastEndOfWindow())
                        .withAllowedLateness(Duration.ZERO)
                        .accumulatingFiredPanes())
                .apply("StreamMetrics", new WindowMetrics());

        IntervalWindow window = new IntervalWindow(new Instant(0), new Instant(10000));
        PAssert.that(batchOut).inWindow(window)
                .containsInAnyOrder("0,10,2,6200,1500.000,ON_TIME,0");
        PAssert.that(streamOut).inWindow(window)
                .containsInAnyOrder("0,10,2,6200,1500.000,ON_TIME,0");
        pipeline.run().waitUntilFinish();
    }

    @Test
    public void fixtureSplitsZone20AcrossSixtySecondWindows() {
        List<Trip> fixture = List.of(
                Trip.parse("a,1735689600000,1735690200000,10,1200"),
                Trip.parse("b,1735689610000,1735690810000,10,1800"),
                Trip.parse("c,1735689620000,1735689920000,20,5000"),
                Trip.parse("d,1735689670000,1735690270000,20,1000"));
        var windowed = Main.batchMetrics(
                pipeline.apply("FixtureWindowed", Create.of(fixture).withCoder(TripCoder.of())), 60, false);
        PAssert.that(windowed).containsInAnyOrder(
                "1735689600000,10,2,3000,900000.000,ON_TIME,0",
                "1735689600000,20,1,5000,300000.000,ON_TIME,0",
                "1735689660000,20,1,1000,600000.000,ON_TIME,0");
        pipeline.run().waitUntilFinish();
    }

    @Test
    public void earlyOnTimeAndLateAccumulatingPanes() {
        var stream = TestStream.create(TripCoder.of())
                .advanceWatermarkTo(new Instant(0))
                .addElements(TimestampedValue.of(A, new Instant(1000)))
                .advanceWatermarkTo(new Instant(5000))
                .advanceWatermarkTo(new Instant(10000))
                .addElements(TimestampedValue.of(B, new Instant(2000)))
                .advanceWatermarkTo(new Instant(21000))
                .advanceWatermarkToInfinity();
        var windowed = pipeline.apply(stream).apply(
                Window.<Trip>into(FixedWindows.of(Duration.millis(10000)))
                        .triggering(AfterWatermark.pastEndOfWindow()
                                .withEarlyFirings(AfterPane.elementCountAtLeast(1))
                                .withLateFirings(AfterPane.elementCountAtLeast(1)))
                        .withAllowedLateness(Duration.millis(10000))
                        .accumulatingFiredPanes())
                .apply(new WindowMetrics());
        PAssert.that(windowed).inWindow(new IntervalWindow(new Instant(0), new Instant(10000)))
                .containsInAnyOrder(
                        "0,10,1,1200,1000.000,EARLY,0",
                        "0,10,1,1200,1000.000,ON_TIME,1",
                        "0,10,2,6200,1500.000,LATE,2");
        pipeline.run().waitUntilFinish();
    }

    @Test
    public void recordsBeamMetricsCounters() {
        var stream = TestStream.create(StringUtf8Coder.of())
                .advanceWatermarkTo(new Instant(0))
                .addElements(
                        TimestampedValue.of(A.encode(), new Instant(1000)),
                        TimestampedValue.of(A.encode(), new Instant(1000)),
                        TimestampedValue.of(B.encode(), new Instant(2000)),
                        TimestampedValue.of("bad-record", new Instant(2500)))
                .advanceWatermarkTo(new Instant(10000))
                .advanceWatermarkToInfinity();
        var validated = pipeline.apply(stream).apply(new Validate());
        var deduped = validated.get(Validate.VALID).apply(new Deduplicate(5000));
        PAssert.that(deduped.apply(new Anomalies(4000))).containsInAnyOrder(B.encode());
        var result = pipeline.run();
        result.waitUntilFinish();
        Map<String, Long> counters = new HashMap<>();
        for (MetricResult<Long> metric : result.metrics()
                .queryMetrics(MetricsFilter.builder().build()).getCounters()) {
            long value;
            try {
                value = metric.getCommitted();
            } catch (UnsupportedOperationException ignored) {
                value = metric.getAttempted();
            }
            counters.put(metric.getName().getName(), value);
        }
        Assert.assertEquals(Long.valueOf(3L), counters.get("valid_trips"));
        Assert.assertEquals(Long.valueOf(1L), counters.get("dead_letter_trips"));
        Assert.assertEquals(Long.valueOf(2L), counters.get("unique_trips"));
        Assert.assertEquals(Long.valueOf(1L), counters.get("duplicate_trips"));
        Assert.assertEquals(Long.valueOf(1L), counters.get("anomaly_trips"));
        Assert.assertEquals(Long.valueOf(2L), counters.get("expired_keys"));
    }

    @Test
    public void totalsCoderRoundTripsAndIsDeterministic() throws Exception {
        TotalsCoder coder = TotalsCoder.of();
        coder.verifyDeterministic();
        WindowMetrics.Totals original = new WindowMetrics.Totals(3, 7000, 5000);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        coder.encode(original, out);
        WindowMetrics.Totals decoded = coder.decode(new ByteArrayInputStream(out.toByteArray()));
        Assert.assertEquals(original, decoded);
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
