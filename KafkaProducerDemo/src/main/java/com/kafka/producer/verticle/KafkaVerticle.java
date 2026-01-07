package com.kafka.producer.verticle;

import com.kafka.producer.helper.Constants;
import com.kafka.producer.helper.KafkaHelper;
import com.kafka.producer.model.User;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.json.JsonObject;
import io.vertx.kafka.client.producer.KafkaProducer;
import io.vertx.kafka.client.producer.KafkaProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

public class KafkaVerticle extends AbstractVerticle {
    private static final Logger LOGGER = LoggerFactory.getLogger(ValidatingVerticle.class);

    private KafkaProducer<String, JsonObject> producer;

    @Override
    public void start(Promise<Void> startPromise) {


        KafkaHelper.loadKafkaConfig(vertx, Constants.KAFKA_PROPERTIES_PATH)
                .onSuccess(config -> {
                    Map<String, String> props = config.mapTo(HashMap.class);
                    producer = KafkaProducer.create(vertx, props);
                    startPromise.complete();
                })
                .onFailure(startPromise::fail);

        final EventBus eventBus = vertx.eventBus();

        MessageConsumer<User> message = eventBus.consumer(Constants.POST_VALIDATION_BUS);
        message.handler(ar -> {
            User user = ar.body();
            ar.reply("Message for username " + user.getUsername() + " received succesfully!");

            JsonObject jsonUser = JsonObject.mapFrom(user);
            System.out.println("--KafkaVerticle----------" + jsonUser);
            KafkaProducerRecord<String, JsonObject> record =
                    KafkaProducerRecord.create(Constants.KAFKA_TOPIC, jsonUser);
            producer.write(record);
        });
    }

    @Override
    public void stop() throws Exception {
        producer.close(res -> {
            if (res.succeeded()) {
                LOGGER.info("Producer is now closed");
            } else {
                LOGGER.warn("Close failed");
            }
        });
        super.stop();
    }
}