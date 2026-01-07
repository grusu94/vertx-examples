package com.kafka.producer.verticle;

import com.kafka.producer.codec.UserCodec;
import com.kafka.producer.helper.BusHelper;
import com.kafka.producer.helper.Constants;
import com.kafka.producer.helper.ReadingVerticleHelper;
import com.kafka.producer.model.User;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.eventbus.MessageCodec;

import java.util.List;

public class ReadingVerticle extends AbstractVerticle {

    @Override
    public void start(Promise<Void> startPromise) {
        ReadingVerticleHelper readingVerticleHelper = new ReadingVerticleHelper();
        Future<List<User>> listEntries = readingVerticleHelper.getListUsers(vertx, Constants.FILE_INPUT_PATH);
        MessageCodec<User, User> userCodec = new UserCodec();
        vertx.eventBus().registerDefaultCodec(User.class, userCodec);

        listEntries.onComplete(readResult -> {
            if (readResult.succeeded()) {
                System.out.println(readResult.result());
                readResult.result().forEach(usr -> {
                    BusHelper.sendUserToBus(vertx, usr, Constants.PRE_VALIDATION_BUS);
                });
            } else {
                throw new RuntimeException("There was some problem in reading from file: ", readResult.cause().getCause());
            }
        });
        startPromise.complete();
    }
}
