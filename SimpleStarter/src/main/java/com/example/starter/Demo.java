package com.example.starter;

import io.vertx.core.DeploymentOptions;
import io.vertx.core.Vertx;
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.impl.logging.LoggerFactory;

import java.util.concurrent.Delayed;

public class Demo {
  public static Logger logger = LoggerFactory.getLogger(Demo.class);

  public static void main(String[] args) {
    Vertx vertx = Vertx.vertx();

    vertx.deployVerticle(new FirstVerticle(), res1 -> {
      if (res1.succeeded()) {
        System.out.println("UP!");
        String deploymentID = res1.result();
        System.out.println("First ID: " + deploymentID);

//        vertx.undeploy(deploymentID, res2 -> {
//          if (res2.succeeded()) {
//            System.out.println("DOWN!");
//          } else {
//            System.out.println("Woops! " + res2.cause().getMessage());
//          }
//        });
      } else {
        System.out.println("Woops!" + res1.cause().getMessage());
      }
    });

    vertx.deployVerticle(new SecondVerticle(), res1 -> {
      if (res1.succeeded()) {
        System.out.println("UP!");
        String deploymentID = res1.result();
        System.out.println("Second ID: " + deploymentID);

//        vertx.undeploy(deploymentID, res2 -> {
//          if (res2.succeeded()) {
//            System.out.println("DOWN!");
//          } else {
//            System.out.println("Woops! " + res2.cause().getMessage());
//          }
//        });
      } else {
        System.out.println("Woops!" + res1.cause().getMessage());
      }
    });

    vertx.deployVerticle(new DemoCompose(), res -> {
      if (res.succeeded()) {
        System.out.println("Message: " + res.result());
      } else {
        System.out.println("Woops: " + res.cause().getMessage());
      }
    });
  }
}
