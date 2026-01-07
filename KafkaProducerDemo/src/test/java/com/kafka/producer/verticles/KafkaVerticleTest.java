package com.kafka.producer.verticles;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.kafka.producer.helper.Constants;
import com.kafka.producer.model.User;
import com.kafka.producer.verticle.KafkaVerticle;
import com.kafka.producer.verticle.ReadingVerticle;
import com.kafka.producer.verticle.ValidatingVerticle;
import io.vertx.core.Vertx;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import io.vertx.kafka.client.consumer.KafkaConsumer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.HashMap;
import java.util.Map;

@ExtendWith(VertxExtension.class)
public class KafkaVerticleTest {

    @BeforeEach
    @DisplayName("Deploy verticles")
    public void prepare(Vertx vertx, VertxTestContext vertxTestContext) {
        vertx.deployVerticle(new ReadingVerticle(), vertxTestContext.completing());
        vertx.deployVerticle(new ValidatingVerticle(), vertxTestContext.completing());
        vertx.deployVerticle(new KafkaVerticle(), vertxTestContext.completing());
    }

    @Test
    @DisplayName("Checking the kafka topic")
    public void checkKafkaTopic(Vertx vertx, VertxTestContext vertxTestContext) {
        Map<String, String> config = new HashMap<>();
        config.put("bootstrap.servers", "localhost:9092");
        config.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        config.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        config.put("group.id", "my_group");
        config.put("auto.offset.reset", "earliest");
        config.put("enable.auto.commit", "false");

        KafkaConsumer<String, String> consumer = KafkaConsumer.create(vertx, config);
        consumer.subscribe(Constants.KAFKA_TOPIC);
        consumer.handler(record -> {
            System.out.println("Processing key=" + record.key() + ",value=" + record.value() +
                    ",partition=" + record.partition() + ",offset=" + record.offset());
            Gson gson = new GsonBuilder().create();
            User user = gson.fromJson(String.valueOf(record.value()), User.class);

            if (user.getUsername().equals("luci33")) {
                Assertions.assertEquals("Ionescu", user.getLastname());
                vertxTestContext.completeNow();
            }
        });
    }
}
