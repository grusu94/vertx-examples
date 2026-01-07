package com.example.starter;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.CompositeFuture;
import io.vertx.core.Future;
import io.vertx.core.Promise;

public class DemoCompose extends AbstractVerticle {
  @Override
  public void start(Promise<Void> startPromise) throws Exception {
//    Future<String> future = firstAsync();
//    future
//      .compose(this::secondAsync)
//      .onComplete(res -> {
//        if (res.succeeded()) {
//          System.out.println("Result: " + res.result());
//        } else {
//          System.out.println("Woops: " + res.cause().getMessage());
//        }
//      });

    Future<String> future = firstAsync();
    Future<String> future2 = secondAsync("Bla bla bla");
    CompositeFuture.all(future, future2).onComplete(compositeFutureAsyncResult -> {
      if (compositeFutureAsyncResult.succeeded()) {
        System.out.println("Result: " + compositeFutureAsyncResult.result());
      } else {
        System.out.println("Woops: " + compositeFutureAsyncResult.cause().getMessage());
      }
    });
  }

  private Future<String> firstAsync() {
    Promise<String> promise = Promise.promise();
    vertx.setTimer(2000, res -> {
      promise.complete("FirstAsyncDone");
    });
    return promise.future();
  }

  private Future<String> secondAsync(String result) {
    Promise<String> promise = Promise.promise();
    vertx.setTimer(1000, res -> {
      promise.complete("SecondAsyncDone" + result);
    });
    return promise.future();
  }
}
