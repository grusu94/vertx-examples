package com.kafka.consumer.verticle;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.kafka.consumer.codec.UserCodec;
import com.kafka.consumer.helper.BusHelper;
import com.kafka.consumer.helper.Constants;
import com.kafka.consumer.helper.KafkaHelper;
import com.kafka.consumer.model.User;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.eventbus.MessageCodec;
import io.vertx.core.json.JsonObject;
import io.vertx.kafka.client.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

public class KafkaReadingVerticle extends AbstractVerticle {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaReadingVerticle.class);
    private KafkaConsumer<String, JsonObject> consumer;

    @Override
    public void start(Promise<Void> startPromise) {

        MessageCodec<User, User> userCodec = new UserCodec();
        vertx.eventBus().registerDefaultCodec(User.class, userCodec);

        KafkaHelper.loadKafkaConfig(vertx, Constants.KAFKA_PROPERTIES_PATH)
                .onSuccess(config -> {
                    Map<String, String> props = config.mapTo(HashMap.class);
                    consumer = KafkaConsumer.create(vertx, props);
                    consumer.subscribe(Constants.KAFKA_TOPIC);
                    consumer.handler(record -> {
                        Gson gson = new GsonBuilder().create();
                        User user = gson.fromJson(String.valueOf(record.value()), User.class);
                        System.out.println("----------" + user);
                        BusHelper.sendUserToBus(vertx, user, Constants.POST_KAFKA_BUS);
                    });
                    startPromise.complete();
                })
                .onFailure(startPromise::fail);
    }

    @Override
    public void stop() throws Exception {
        consumer.close(res -> {
            if (res.succeeded()) {
                LOGGER.info("Consumer is now closed");
            } else {
                LOGGER.warn("Close failed");
            }
        });
        super.stop();
    }
}
