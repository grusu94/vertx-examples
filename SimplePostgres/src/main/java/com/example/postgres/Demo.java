package com.example.postgres;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;

public class Demo extends AbstractVerticle {

  @Override
  public void start(Promise<Void> startPromise) {
    vertx.deployVerticle(new MainVerticle());
    startPromise.complete();
  }
}
