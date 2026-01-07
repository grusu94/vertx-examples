package com.kafka.consumer.helper;

import com.kafka.consumer.model.User;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.EventBus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BusHelper {
    private static final Logger LOGGER = LoggerFactory.getLogger(BusHelper.class);

    public static void sendUserToBus(Vertx vertx, User user, String topic) {
        EventBus eventBus = vertx.eventBus();
        eventBus.request(topic, user, ar -> {
            if (ar.succeeded()) {
                LOGGER.debug("Response from {}: {}", topic, ar.result().body());
            }
        });
    }
}
