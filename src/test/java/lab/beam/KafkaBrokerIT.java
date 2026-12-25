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
    @Test public void roundTrip() throws Exception {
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
}
