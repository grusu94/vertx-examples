package com.example.starter;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.impl.logging.LoggerFactory;

public class FirstVerticle extends AbstractVerticle {
  Logger logger = LoggerFactory.getLogger(FirstVerticle.class);
  @Override
  public void start(Promise<Void> startPromise) throws Exception {
    logger.info("Let's start the firstVerticle");
    vertx.setTimer(2000, handler -> {
      logger.info("firstVerticle has started...");
      startPromise.complete();
    });
  }

  @Override
  public void stop(Promise<Void> stopPromise) throws Exception {
    logger.info("Let's stop the firstVerticle");
    vertx.setTimer(2000, handler -> {
      logger.info("firstVerticle has stoped...");
      stopPromise.complete();
    });
  }
}
