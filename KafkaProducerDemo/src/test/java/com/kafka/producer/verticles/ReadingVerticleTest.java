package com.kafka.producer.verticles;

import com.kafka.producer.helper.Constants;
import com.kafka.producer.model.User;
import com.kafka.producer.verticle.ReadingVerticle;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(VertxExtension.class)
public class ReadingVerticleTest {

    @BeforeEach
    @DisplayName("Deploy verticle")
    public void prepare(Vertx vertx, VertxTestContext vertxTestContext) {
        vertx.deployVerticle(new ReadingVerticle(), vertxTestContext.completing());
    }

    @Test
    @DisplayName("Checking the event bus messages")
    public void checkEventBusMessages(Vertx vertx, VertxTestContext vertxTestContext) {
        EventBus eventBus = vertx.eventBus();
        MessageConsumer<User> message = eventBus.consumer(Constants.PRE_VALIDATION_BUS);
        message.handler(res -> {
            User user = res.body();
            if (user.getUsername().contains("luci33")) {
                vertxTestContext.completeNow();
            }
        });

    }
}
