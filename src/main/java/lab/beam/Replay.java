package lab.beam;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/** Replays canonical taxi records using Kafka create-time as event time. */
public final class Replay {
    private Replay() {}
    public static void main(String[] args) throws Exception {
        if (args.length < 8 || args.length > 10) {
            throw new IllegalArgumentException("Replay input broker topic count rate seed duplicateProbability lateProbability [jitterMs] [lateDelayMs]");
        }
        List<Trip> source = Files.readAllLines(Path.of(args[0])).stream().map(Trip::parse).toList();
        int count = Integer.parseInt(args[3]);
        double rate = Double.parseDouble(args[4]);
        Random random = new Random(Long.parseLong(args[5]));
        double duplicate = Double.parseDouble(args[6]);
        double late = Double.parseDouble(args[7]);
        int jitter = args.length > 8 ? Integer.parseInt(args[8]) : 5000;
        long lateDelay = args.length > 9 ? Long.parseLong(args[9]) : 120000;
        if (jitter < 0 || lateDelay < 0 || source.isEmpty() || count < 1 || !Double.isFinite(rate) || rate <= 0
                || !(duplicate >= 0 && duplicate <= 1) || !(late >= 0 && late <= 1)) {
            throw new IllegalArgumentException("Invalid replay parameters");
        }
        Properties properties = new Properties();
        properties.put("bootstrap.servers", args[1]);
        properties.put("acks", "all");
        properties.put("enable.idempotence", "true");
        long anchor = System.currentTimeMillis();
        long start = System.nanoTime();
        List<Trip> previous = new ArrayList<>();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties,
                new StringSerializer(), new StringSerializer())) {
            for (int i = 0; i < count; i++) {
                long remaining = (long) (i * 1e9 / rate) - (System.nanoTime() - start);
                if (remaining > 0) Thread.sleep(remaining / 1000000, (int) (remaining % 1000000));
                Trip trip = source.get(i % source.size());
                long eventTime = anchor + (long) (i * 1000 / rate) - (jitter == 0 ? 0 : random.nextInt(jitter));
                if (random.nextDouble() < late) eventTime -= lateDelay;
                Trip event = trip.shift(eventTime - trip.pickup(), "replay-" + anchor + "-" + i);
                if (!previous.isEmpty() && random.nextDouble() < duplicate) {
                    event = previous.get(random.nextInt(previous.size()));
                }
                previous.add(event);
                producer.send(new ProducerRecord<>(args[2], null, event.pickup(), event.id(), event.encode())).get();
            }
        }
        System.out.println("Acknowledged " + count + " events");
    }
}
