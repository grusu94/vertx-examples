import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.kafka.client.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

public class KafkaCons extends AbstractVerticle {
    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaCons.class);
    KafkaConsumer<String, String> consumer;

    @Override
    public void start(Promise<Void> startPromise) throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("bootstrap.servers", "localhost:9092");
        config.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        config.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        config.put("group.id", "my_group");
        config.put("auto.offset.reset", "earliest");
        config.put("enable.auto.commit", "false");

        // use consumer for interacting with Apache Kafka
        consumer = KafkaConsumer.create(vertx, config);

        String topic = "topic1";
        consumer.subscribe(topic , res -> {
            if (res.succeeded()) {
                LOGGER.debug("Subscribed");
            } else {
                LOGGER.debug("Failed");
            }
        });

        consumer.handler(record -> {
            System.out.println("Processing key=" + record.key() + ",value=" + record.value() +
                    ",partition=" + record.partition() + ",offset=" + record.offset());
        });
    }

    @Override
    public void stop(Promise<Void> stopPromise) throws Exception {
        consumer.close(res -> {
            if (res.succeeded()) {
                System.out.println("Consumer is now closed");
            } else {
                System.out.println("Close failed");
            }
        });
    }
}
