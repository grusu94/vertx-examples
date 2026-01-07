package com.kafka.consumer.verticle;

import com.kafka.consumer.helper.Constants;
import com.kafka.consumer.helper.FileHelper;
import com.kafka.consumer.model.User;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BusReceivingVerticle extends AbstractVerticle {

    private static final Logger LOGGER = LoggerFactory.getLogger(BusReceivingVerticle.class);
    private FileHelper fileHelper;

    public BusReceivingVerticle(FileHelper fileHelper) {
        this.fileHelper = fileHelper;
    }

    @Override
    public void start(Promise<Void> startPromise) {
        fileHelper.truncateFile(vertx);
        JsonArray jsonArray = new JsonArray();
        final EventBus eventBus = vertx.eventBus();
        MessageConsumer<User> message = eventBus.consumer(Constants.POST_KAFKA_BUS);
        message.handler(res -> {
            User user = res.body();
            res.reply("Message for username " + user.getUsername() + " received succesfully!");
            JsonObject userJson = JsonObject.mapFrom(user);
            System.out.println("-----------" + userJson);
            JsonObject completeJson = new JsonObject().put(user.getUsername(), userJson);
            jsonArray.add(completeJson);

            fileHelper.writeToFile(vertx, jsonArray);
        }).completionHandler(c -> startPromise.complete());

    }
}
