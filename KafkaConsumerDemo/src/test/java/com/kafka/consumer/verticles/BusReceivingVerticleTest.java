package com.kafka.consumer.verticles;

import com.kafka.consumer.helper.FileHelper;
import com.kafka.consumer.helper.VerticleHelper;
import com.kafka.consumer.verticle.BusReceivingVerticle;
import com.kafka.consumer.verticle.KafkaReadingVerticle;
import io.vertx.core.Vertx;
import io.vertx.junit5.Checkpoint;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(VertxExtension.class)
public class BusReceivingVerticleTest {
    FileHelper fileHelper = new FileHelper("src/test/resources/outputFile.json");

    @Test
    @DisplayName("Checking the file after writing to it V1")
    public void checkWritingToFileV1(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();

        VerticleHelper.deployByVerticle(vertx, new BusReceivingVerticle(fileHelper));
        VerticleHelper.deployByName(vertx, KafkaReadingVerticle.class.getName());

        vertx.setTimer(5000, timer -> {
            fileHelper.getAllUsers(vertx)
                    .onComplete(ar -> {
                        vertxTestContext.verify(() -> {
                            Assertions.assertTrue(ar.succeeded());
                            Assertions.assertTrue(ar.result().getJsonObject(0).containsKey("luci24"));
                            checkpoint.flag();
                        });
                    });
        });
    }

    @Test
    @DisplayName("Checking the file after writing to it V2")
    public void checkWritingToFileV2(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();

        VerticleHelper.deployByVerticle(vertx, new BusReceivingVerticle(fileHelper));
        VerticleHelper.deployByName(vertx, KafkaReadingVerticle.class.getName());

        vertx.setPeriodic(1000, timer -> {
            fileHelper.getFileProps(vertx).onComplete(r -> {
                long size = r.result().size();
                System.out.println("File size: " + size);
                if (size != 0) {
                    vertx.cancelTimer(timer);
                    fileHelper.getAllUsers(vertx)
                            .onComplete(ar -> {
                                vertxTestContext.verify(() -> {
                                    Assertions.assertTrue(ar.succeeded());
                                    Assertions.assertTrue(ar.result().getJsonObject(0).containsKey("luci24"));
                                    checkpoint.flag();
                                });
                            });
                }
            });
        });
    }
}
