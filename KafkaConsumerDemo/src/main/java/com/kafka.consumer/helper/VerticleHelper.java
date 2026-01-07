package com.kafka.consumer.helper;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Verticle;
import io.vertx.core.Vertx;

public class VerticleHelper {

    public static Future<Void> deployByName(Vertx vertx, String name){
        final Promise<Void> promise = Promise.promise();
        vertx.deployVerticle(name, res -> {
            if(res.failed()){
                promise.fail(res.cause());
            } else {
                promise.complete();
            }
        });
        return promise.future();
    }

    public static Future<Void> deployByVerticle(Vertx vertx, Verticle verticle){
        final Promise<Void> promise = Promise.promise();
        vertx.deployVerticle(verticle, res -> {
            if(res.failed()){
                promise.fail(res.cause());
            } else {
                promise.complete();
            }
        });
        return promise.future();
    }
}
