package com.kafka.consumer.verticles;

import com.kafka.consumer.helper.Constants;
import com.kafka.consumer.model.User;
import com.kafka.consumer.verticle.KafkaReadingVerticle;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(VertxExtension.class)
public class KafkaReadingVerticleTest {

    @BeforeEach
    @DisplayName("Deploy verticle")
    public void prepare(Vertx vertx, VertxTestContext vertxTestContext) {
        vertx.deployVerticle(new KafkaReadingVerticle(), vertxTestContext.completing());
    }

    @Test
    @DisplayName("Checking the eventBus after Kafka")
    public void checkEventBusAfterKafka(Vertx vertx, VertxTestContext vertxTestContext) {
        EventBus eventBus = vertx.eventBus();
        MessageConsumer<User> message = eventBus.consumer(Constants.POST_KAFKA_BUS);
        message.handler(res -> {
            User user = res.body();
            if ("luci24".equals(user.getUsername())) {
                Assertions.assertEquals("Ionescu", user.getLastname());
                vertxTestContext.completeNow();
            }
        });
    }
}
