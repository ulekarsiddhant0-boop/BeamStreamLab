package lab.beam;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Finite real-broker workload measuring both overall (cold-start included) and
 * post-warmup steady-state audit latency, while tracking window revisions by pane index.
 */
public final class StreamBenchmark {
    private StreamBenchmark() {}

    private record ZoneWindow(long start, int zone) {}
    private record PaneObservation(long paneIndex, double count, double cents, double avgDuration) {}
    private record Totals(long count, long cents, long duration) {
        Totals add(Trip trip) {
            return new Totals(count + 1, cents + trip.cents(), duration + trip.dropoff() - trip.pickup());
        }
    }

    private static final long DEFAULT_ANOMALY_CENTS = 4000L;

    public static void main(String[] args) throws Exception {
        if (args.length < 6 || args.length > 8) {
            throw new IllegalArgumentException(
                    "StreamBenchmark input broker count rate windowSeconds seed [stream|stateful] [runner]");
        }
        String mode = args.length >= 7 ? args[6] : "stream";
        String runner = args.length >= 8 ? args[7] : "DirectRunner";
        if (!mode.equals("stream") && !mode.equals("stateful")) {
            throw new IllegalArgumentException("mode must be stream or stateful");
        }
        List<Trip> source = Files.readAllLines(Path.of(args[0])).stream()
                .filter(line -> !line.isBlank()).map(Trip::parse).toList();
        int count = Integer.parseInt(args[2]);
        double rate = Double.parseDouble(args[3]);
        long window = Long.parseLong(args[4]);
        long seed = Long.parseLong(args[5]);
        if (source.isEmpty() || count < 1 || !(rate > 0 && Double.isFinite(rate)) || window < 1) {
            throw new IllegalArgumentException("Invalid workload");
        }
        int warmupCount = Math.min(count / 4, 25);
        String topic = "beam-bench-" + UUID.randomUUID();
        Properties config = new Properties();
        config.put("bootstrap.servers", args[1]);
        config.put("group.id", topic);
        config.put("auto.offset.reset", "earliest");
        config.put("acks", "all");
        List<String> topics = new ArrayList<>(List.of(topic, topic + "-audit", topic + "-metrics", topic + "-dead"));
        if (mode.equals("stateful")) {
            topics.add(topic + "-anomalies");
        }
        var pool = Executors.newFixedThreadPool(2);
        Map<String, Long> sent = new ConcurrentHashMap<>();
        Map<ZoneWindow, Totals> expected = new HashMap<>();
        Set<String> expectedAnomalies = new HashSet<>();
        Random random = new Random(seed);
        try (AdminClient admin = AdminClient.create(config);
             KafkaProducer<String, String> producer = new KafkaProducer<>(config,
                     new StringSerializer(), new StringSerializer());
             KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config,
                     new StringDeserializer(), new StringDeserializer())) {
            admin.createTopics(topics.stream().map(name -> new NewTopic(name, 1, (short) 1))
                    .toList()).all().get(30, TimeUnit.SECONDS);
            long pipelineStart = System.nanoTime();
            var result = pool.submit(() -> Main.main(new String[]{"--runner=" + runner,
                    "--mode=" + mode, "--broker=" + args[1], "--topic=" + topic,
                    "--fromBeginning=true", "--maxRecords=" + count, "--auditEvents=true",
                    "--windowSeconds=" + window, "--latenessSeconds=30",
                    "--anomalyCents=" + DEFAULT_ANOMALY_CENTS, "--earlyCount=" + (count + 1)}));
            try {
                List<String> subscribed = new ArrayList<>(List.of(
                        topic + "-audit", topic + "-metrics", topic + "-dead"));
                if (mode.equals("stateful")) {
                    subscribed.add(topic + "-anomalies");
                }
                consumer.subscribe(subscribed);
                var production = pool.submit(() -> {
                    long producerStart = System.nanoTime();
                    for (int i = 0; i < count; i++) {
                        long remaining = (long) (i * 1e9 / rate) - (System.nanoTime() - producerStart);
                        if (remaining > 0) {
                            Thread.sleep(remaining / 1000000, (int) (remaining % 1000000));
                        }
                        Trip template = source.get(random.nextInt(source.size()));
                        long now = System.currentTimeMillis();
                        Trip event = template.shift(now - template.pickup(), "event-" + i);
                        sent.put(event.id(), System.nanoTime());
                        if (mode.equals("stateful") && event.cents() >= DEFAULT_ANOMALY_CENTS) {
                            expectedAnomalies.add(event.id());
                        }
                        producer.send(new ProducerRecord<>(topic, null, now, event.id(), event.encode())).get();
                        ZoneWindow key = new ZoneWindow(now / (window * 1000) * window * 1000, event.zone());
                        expected.compute(key, (ignored, current) -> (current == null
                                ? new Totals(0, 0, 0) : current).add(event));
                    }
                    return (System.nanoTime() - producerStart) / 1000000;
                });
                Map<String, Double> latencies = new HashMap<>();
                Map<ZoneWindow, PaneObservation> observed = new HashMap<>();
                Set<String> observedAnomalies = new HashSet<>();
                long deadline = System.nanoTime() + Duration.ofSeconds(150).toNanos();
                int emptyPollsAfterDone = 0;
                while (System.nanoTime() < deadline) {
                    var polled = consumer.poll(Duration.ofMillis(100));
                    for (var item : polled) {
                        if (item.topic().equals(topic + "-audit")) {
                            Trip trip = Trip.parse(item.value());
                            if (sent.containsKey(trip.id())) {
                                latencies.putIfAbsent(trip.id(),
                                        (System.nanoTime() - sent.get(trip.id())) / 1e6);
                            }
                        } else if (item.topic().equals(topic + "-metrics")) {
                            String[] fields = item.value().split(",");
                            ZoneWindow key = new ZoneWindow(Long.parseLong(fields[0]),
                                    Integer.parseInt(fields[1]));
                            long paneIndex = Long.parseLong(fields[6]);
                            PaneObservation candidate = new PaneObservation(
                                    paneIndex,
                                    Double.parseDouble(fields[2]),
                                    Double.parseDouble(fields[3]),
                                    Double.parseDouble(fields[4]));
                            observed.merge(key, candidate,
                                    (prev, next) -> next.paneIndex() >= prev.paneIndex() ? next : prev);
                        } else if (item.topic().equals(topic + "-anomalies")) {
                            observedAnomalies.add(Trip.parse(item.value()).id());
                        } else {
                            throw new IllegalStateException("Unexpected dead letter: " + item.value());
                        }
                    }
                    if (result.isDone() && production.isDone()) {
                        production.get();
                        result.get();
                        boolean allSeen = latencies.size() == count
                                && observed.size() == expected.size()
                                && (!mode.equals("stateful") || observedAnomalies.equals(expectedAnomalies));
                        if (allSeen && polled.isEmpty()) {
                            emptyPollsAfterDone++;
                            if (emptyPollsAfterDone >= 3) {
                                break;
                            }
                        } else {
                            emptyPollsAfterDone = 0;
                        }
                    } else {
                        if (result.isDone()) {
                            result.get();
                        }
                        if (production.isDone()) {
                            production.get();
                        }
                    }
                }
                long producerMillis = production.get(10, TimeUnit.SECONDS);
                result.get(10, TimeUnit.SECONDS);
                if (latencies.size() != count || !observed.keySet().equals(expected.keySet())) {
                    throw new IllegalStateException("Missing audit records or windows");
                }
                if (mode.equals("stateful") && !observedAnomalies.equals(expectedAnomalies)) {
                    throw new IllegalStateException("Anomaly mismatch: observed="
                            + observedAnomalies.size() + " expected=" + expectedAnomalies.size());
                }
                for (var entry : expected.entrySet()) {
                    Totals value = entry.getValue();
                    PaneObservation actual = observed.get(entry.getKey());
                    if (actual.count() != value.count || actual.cents() != value.cents
                            || Math.abs(actual.avgDuration() - (double) value.duration / value.count) >= .001) {
                        throw new IllegalStateException("Incorrect window totals: " + entry.getKey());
                    }
                }
                List<Double> allSorted = new ArrayList<>(latencies.values());
                allSorted.sort(Double::compare);
                List<Double> steadySorted = new ArrayList<>();
                for (int i = warmupCount; i < count; i++) {
                    steadySorted.add(latencies.get("event-" + i));
                }
                steadySorted.sort(Double::compare);
                long wall = (System.nanoTime() - pipelineStart) / 1000000;
                System.out.printf(Locale.ROOT,
                        "STREAM_RESULT=%s,%d,%.3f,%d,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%d%n",
                        mode, count, rate, window, seed, producerMillis, wall,
                        percentile(allSorted, .50), percentile(allSorted, .95), percentile(allSorted, .99),
                        percentile(steadySorted, .50), percentile(steadySorted, .95), percentile(steadySorted, .99),
                        expected.size());
            } finally {
                result.cancel(true);
                admin.deleteTopics(topics).all().get(30, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private static double percentile(List<Double> values, double fraction) {
        return values.get((int) Math.ceil(values.size() * fraction) - 1);
    }
}
