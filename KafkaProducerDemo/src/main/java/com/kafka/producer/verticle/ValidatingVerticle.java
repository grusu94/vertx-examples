package com.kafka.producer.verticle;

import com.kafka.producer.helper.BusHelper;
import com.kafka.producer.helper.Constants;
import com.kafka.producer.helper.ValidationHelper;
import com.kafka.producer.model.User;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.CompositeFuture;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.MessageConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ValidatingVerticle extends AbstractVerticle {

    private static final Logger LOGGER = LoggerFactory.getLogger(ValidatingVerticle.class);

    @Override
    public void start(Promise<Void> startPromise) {
        final EventBus eventBus = vertx.eventBus();
        MessageConsumer<User> message = eventBus.consumer(Constants.PRE_VALIDATION_BUS);
        message.handler(res -> {
            User user = res.body();
            res.reply("Message for username " + user.getUsername() + " received succesfully!");

            Future<User> usernameValidation = ValidationHelper.validateUsernameLowercase(user);
            Future<User> ageValidation = ValidationHelper.validateAgeGreaterThan18(user);
            CompositeFuture.all(usernameValidation, ageValidation).onComplete( ar -> {
                if (ar.succeeded()) {
                    BusHelper.sendUserToBus(vertx, user, Constants.POST_VALIDATION_BUS);
                } else {
                    LOGGER.info(ar.cause().getMessage());
                }
            });
        }).completionHandler(res -> startPromise.complete());
    }
}
