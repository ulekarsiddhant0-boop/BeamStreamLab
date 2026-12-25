package lab.beam;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.kafka.KafkaIO;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Values;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.Assert;
import org.junit.Test;

public class KafkaBrokerIT {
    @Test(timeout = 180000) public void roundTrip() throws Exception {
        String topic = "beam-test-" + UUID.randomUUID();
        Properties config = new Properties();
        config.put("bootstrap.servers", System.getProperty("broker", "localhost:29092"));
        config.put("group.id", topic);
        config.put("auto.offset.reset", "earliest");
        String record = "a,1000,2000,10,1200";
        try (AdminClient admin = AdminClient.create(config)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(config,
                    new StringSerializer(), new StringSerializer());
                 KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config,
                    new StringDeserializer(), new StringDeserializer())) {
                producer.send(new ProducerRecord<>(topic, "a", record)).get();
                consumer.subscribe(List.of(topic));
                long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                boolean found = false;
                while (!found && System.nanoTime() < deadline) {
                    for (var item : consumer.poll(Duration.ofMillis(500))) {
                        found |= record.equals(item.value());
                    }
                }
                Assert.assertTrue("Expected record was received", found);
                Pipeline pipeline = Pipeline.create();
                var validated = pipeline.apply(KafkaIO.<String, String>read()
                        .withBootstrapServers(config.getProperty("bootstrap.servers"))
                        .withTopic(topic)
                        .withKeyDeserializer(StringDeserializer.class)
                        .withValueDeserializer(StringDeserializer.class)
                        .withConsumerConfigUpdates(Map.of("auto.offset.reset", "earliest"))
                        .withMaxNumRecords(1)
                        .withoutMetadata()).apply(Values.create()).apply(new Validate());
                PAssert.that(validated.get(Validate.VALID)).containsInAnyOrder(Trip.parse(record));
                PAssert.that(validated.get(Validate.DEAD)).empty();
                pipeline.run().waitUntilFinish();
            } finally {
                admin.deleteTopics(List.of(topic)).all().get();
            }
        }
    }

    @Test(timeout = 180000) public void finiteStatefulReplayProducesMetricsAndDeadLetter() throws Exception {
        String topic = "beam-stateful-" + UUID.randomUUID();
        String broker = System.getProperty("broker", "localhost:29092");
        Properties config = new Properties();
        config.put("bootstrap.servers", broker);
        config.put("group.id", topic);
        config.put("auto.offset.reset", "earliest");
        List<String> topics = List.of(topic, topic + "-metrics", topic + "-dead", topic + "-anomalies");
        long time = System.currentTimeMillis() / 60000 * 60000;
        String a = new Trip("a", time, time + 1000, 10, 1000).encode();
        String b = new Trip("b", time + 1, time + 2001, 10, 5000).encode();
        try (AdminClient admin = AdminClient.create(config)) {
            admin.createTopics(topics.stream().map(name -> new NewTopic(name, 1, (short) 1))
                    .toList()).all().get();
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(config,
                    new StringSerializer(), new StringSerializer());
                 KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config,
                    new StringDeserializer(), new StringDeserializer())) {
                for (String value : List.of(a, a, b, "bad")) {
                    producer.send(new ProducerRecord<>(topic, null, time, null, value)).get();
                }
                Main.main(new String[]{"--mode=stateful", "--broker=" + broker,
                        "--topic=" + topic, "--maxRecords=4", "--fromBeginning=true",
                        "--windowSeconds=60", "--earlyCount=100"});
                consumer.subscribe(topics.subList(1, topics.size()));
                boolean metrics = false;
                boolean dead = false;
                boolean anomaly = false;
                long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                while (!(metrics && dead && anomaly) && System.nanoTime() < deadline) {
                    for (var item : consumer.poll(Duration.ofMillis(500))) {
                        metrics |= item.topic().equals(topic + "-metrics")
                                && item.value().startsWith(time + ",10,2,6000,1500.000,");
                        dead |= item.topic().equals(topic + "-dead") && item.value().endsWith("bad");
                        anomaly |= item.topic().equals(topic + "-anomalies") && item.value().equals(b);
                    }
                }
                Assert.assertTrue("Expected metrics", metrics);
                Assert.assertTrue("Expected dead letter", dead);
                Assert.assertTrue("Expected anomaly", anomaly);
            } finally {
                admin.deleteTopics(topics).all().get();
            }
        }
    }
}
