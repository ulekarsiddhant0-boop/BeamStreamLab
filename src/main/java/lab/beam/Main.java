package lab.beam;

import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.kafka.KafkaIO;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.transforms.WithTimestamps;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.AfterWatermark;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.joda.time.Duration;
import org.joda.time.Instant;

public final class Main {
    public interface Options extends StreamingOptions {
        @Default.String("batch") String getMode();
        void setMode(String value);
        @Default.String("data/fixture.csv") String getInput();
        void setInput(String value);
        @Default.String("output/metrics") String getOutput();
        void setOutput(String value);
        @Default.String("localhost:29092") String getBroker();
        void setBroker(String value);
        @Default.String("trips") String getTopic();
        void setTopic(String value);
        @Default.Long(60) long getWindowSeconds();
        void setWindowSeconds(long value);
        @Default.Long(30) long getLatenessSeconds();
        void setLatenessSeconds(long value);
        @Default.Long(100) long getEarlyCount();
        void setEarlyCount(long value);
        @Default.Long(0) long getMaxRecords();
        void setMaxRecords(long value);
        @Default.Boolean(false) boolean getFromBeginning();
        void setFromBeginning(boolean value);
        @Default.Boolean(false) boolean getAuditEvents();
        void setAuditEvents(boolean value);
        @Default.Boolean(false) boolean getBatchGlobal();
        void setBatchGlobal(boolean value);
        @Default.Long(4000) long getAnomalyCents();
        void setAnomalyCents(long value);
    }

    public static void main(String[] args) {
        Options options = PipelineOptionsFactory.fromArgs(args).withValidation().as(Options.class);
        if (options.getWindowSeconds() <= 0 || options.getLatenessSeconds() < 0
                || options.getMaxRecords() < 0 || options.getEarlyCount() <= 0
                || options.getEarlyCount() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid windows or trigger settings");
        }
        Pipeline pipeline = Pipeline.create(options);
        switch (options.getMode()) {
            case "batch" -> batch(pipeline, options);
            case "stream", "stateful" -> stream(pipeline, options);
            default -> throw new IllegalArgumentException("Unknown mode " + options.getMode());
        }
        long start = System.nanoTime();
        PipelineResult result = pipeline.run();
        result.waitUntilFinish();
        System.out.printf("RUN_MS=%d%n", (System.nanoTime() - start) / 1000000);
        if (result.getState() != PipelineResult.State.DONE) {
            throw new IllegalStateException("Pipeline finished in " + result.getState());
        }
        printCounters(result);
    }

    private static void printCounters(PipelineResult result) {
        try {
            for (MetricResult<Long> metric : result.metrics()
                    .queryMetrics(MetricsFilter.builder().build()).getCounters()) {
                long value;
                try {
                    value = metric.getCommitted();
                } catch (UnsupportedOperationException ignored) {
                    value = metric.getAttempted();
                }
                System.out.printf("METRIC_%s=%d%n", metric.getName().getName(), value);
            }
        } catch (UnsupportedOperationException ignored) {
            // Some portable runners do not support metric querying after completion.
        }
    }

    /**
     * Attaches event-time pickup timestamps and fixed windows in batch mode so
     * batch and stream pipelines produce identical window keys on the same input.
     * Pass {@code --batchGlobal=true} to aggregate in a single global window.
     */
    static PCollection<String> batchMetrics(PCollection<Trip> valid, long windowSeconds, boolean global) {
        PCollection<Trip> scoped = valid;
        if (!global) {
            scoped = valid.apply("Assign pickup event time",
                    WithTimestamps.of(trip -> Instant.ofEpochMilli(trip.pickup())))
                    .setCoder(TripCoder.of())
                    .apply("Batch fixed windows",
                            Window.into(FixedWindows.of(Duration.standardSeconds(windowSeconds))));
        }
        return scoped.apply(new WindowMetrics());
    }

    private static void batch(Pipeline pipeline, Options options) {
        PCollectionTuple validated = pipeline.apply(TextIO.read().from(options.getInput()))
                .apply(new Validate());
        batchMetrics(validated.get(Validate.VALID), options.getWindowSeconds(), options.getBatchGlobal())
                .apply("Metrics file", TextIO.write().to(options.getOutput()).withSuffix(".csv").withoutSharding());
        validated.get(Validate.DEAD)
                .apply("Dead file", TextIO.write().to(options.getOutput() + "-dead").withoutSharding());
    }

    private static void stream(Pipeline pipeline, Options options) {
        KafkaIO.Read<String, String> read = KafkaIO.<String, String>read()
                .withBootstrapServers(options.getBroker()).withTopic(options.getTopic())
                .withKeyDeserializer(StringDeserializer.class)
                .withValueDeserializer(StringDeserializer.class)
                .withCreateTime(Duration.standardSeconds(options.getLatenessSeconds()));
        if (options.getFromBeginning()) {
            read = read.withConsumerConfigUpdates(Map.of("auto.offset.reset", "earliest"));
        }
        if (options.getMaxRecords() > 0) {
            read = read.withMaxNumRecords(options.getMaxRecords());
        }
        PCollectionTuple validated = pipeline.apply(read.withoutMetadata())
                .apply(Values.create()).apply(new Validate());
        writeKafka(validated.get(Validate.DEAD), options, "dead");
        PCollection<Trip> trips = validated.get(Validate.VALID);
        if (options.getMode().equals("stateful")) {
            trips = trips.apply(new Deduplicate(Duration.standardSeconds(
                    options.getWindowSeconds() + options.getLatenessSeconds()).getMillis()));
            writeKafka(trips.apply(new Anomalies(options.getAnomalyCents())), options, "anomalies");
        }
        if (options.getAuditEvents()) {
            writeKafka(trips.apply("Audit accepted events", MapElements.into(TypeDescriptors.strings())
                    .via(Trip::encode)), options, "audit");
        }
        PCollection<String> metrics = trips.apply(Window.<Trip>into(
                        FixedWindows.of(Duration.standardSeconds(options.getWindowSeconds())))
                .triggering(AfterWatermark.pastEndOfWindow()
                        .withEarlyFirings(AfterPane.elementCountAtLeast((int) options.getEarlyCount()))
                        .withLateFirings(AfterPane.elementCountAtLeast(1)))
                .withAllowedLateness(Duration.standardSeconds(options.getLatenessSeconds()))
                .accumulatingFiredPanes()).apply(new WindowMetrics());
        writeKafka(metrics, options, "metrics");
    }

    private static void writeKafka(PCollection<String> values, Options options, String suffix) {
        values.apply("Kafka " + suffix, KafkaIO.<Void, String>write()
                .withBootstrapServers(options.getBroker()).withTopic(options.getTopic() + "-" + suffix)
                .withValueSerializer(StringSerializer.class).values());
    }
}
