package com.kafka.producer.helper;

import com.kafka.producer.codec.UserCodec;
import com.kafka.producer.model.User;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.MessageCodec;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.junit5.Checkpoint;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(VertxExtension.class)
public class BusHelperTest {

    @Test
    @DisplayName("Check bus succeeding")
    public void checkBusSucceeding(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        User user = new User("luci33", "Ionescu", "Lucian", 33, "italiana");
        String topic = "pre_validation_topic";
        MessageCodec userCodec = new UserCodec();
        vertx.eventBus().registerDefaultCodec(User.class, userCodec);
        BusHelper.sendUserToBus(vertx, user, topic);

        EventBus eventBus = vertx.eventBus();
        MessageConsumer<User> message = eventBus.consumer(topic);
        message.handler(res -> {
            User usr = res.body();
            if ("luci33".equals(usr.getUsername())) {
                Assertions.assertTrue(("ionescu").equalsIgnoreCase(usr.getLastname()));
                checkpoint.flag();
            }

        });
    }
}
