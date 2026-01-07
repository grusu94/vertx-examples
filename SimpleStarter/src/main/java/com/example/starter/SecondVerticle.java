package com.example.starter;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.impl.logging.LoggerFactory;

public class SecondVerticle extends AbstractVerticle {
  Logger logger = LoggerFactory.getLogger(FirstVerticle.class);
  @Override
  public void start(Promise<Void> startPromise) throws Exception {
    logger.info("Let's start the secondVerticle");
    vertx.setTimer(1000, handler -> {
      logger.info("secondVerticle has started...");
      startPromise.complete();
    });
  }

  @Override
  public void stop(Promise<Void> stopPromise) throws Exception {
    logger.info("Let's stop the secondVerticle");
    vertx.setTimer(1000, handler -> {
      logger.info("secondVerticle has stoped...");
      stopPromise.complete();
    });
  }
}
