import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.json.JsonObject;
import io.vertx.kafka.client.consumer.KafkaConsumer;
import io.vertx.kafka.client.producer.KafkaProducer;
import io.vertx.kafka.client.producer.KafkaProducerRecord;
import io.vertx.kafka.client.producer.RecordMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

public class KafkaProd extends AbstractVerticle {
    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaProd.class);
    KafkaProducer<String, String> producer;

    @Override
    public void start(Promise<Void> startPromise) throws Exception {

        Map<String, String> config = new HashMap<>();
        config.put("bootstrap.servers", "localhost:9092");
        config.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        config.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        config.put("acks", "1");

        // use producer for interacting with Apache Kafka
        producer = KafkaProducer.create(vertx, config);

        for (int i = 0; i < 5; i++) {
            // only topic and message value are specified, round robin on destination partitions
            String message = "message_" + i;
            KafkaProducerRecord<String, String> record =
                    KafkaProducerRecord.create("topic1", message);

            //System.out.println("Record: " + message + " sent to topic succesfully");
            producer.write(record, res -> {
                if (res.succeeded()) {
                    System.out.println("Record: " + message + " sent to topic succesfully");
                } else {
                    System.out.println("Woops");
                }
            });
        }
    }

    @Override
    public void stop(Promise<Void> stopPromise) throws Exception {
        producer.close(res -> {
            if (res.succeeded()) {
                System.out.println("Producer is now closed");
            } else {
                System.out.println("Close failed");
            }
        });
    }
}
