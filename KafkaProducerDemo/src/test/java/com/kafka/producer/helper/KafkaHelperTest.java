package com.kafka.producer.helper;

import io.vertx.core.Vertx;
import io.vertx.junit5.Checkpoint;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(VertxExtension.class)
public class KafkaHelperTest {

    @Test
    @DisplayName("Check load kafka configuration successfully")
    public void loadKafkaConfigutationSuccessfully(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        KafkaHelper.loadKafkaConfig(vertx, "src/test/resources/kafka.properties").onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.succeeded());
                Assertions.assertEquals("localhost:9092", ar.result().getString("bootstrap.servers"));
                checkpoint.flag();
            });
        });
    }

    @Test
    @DisplayName("Check load kafka configuration unsuccesfully")
    public void loadKafkaConfigutationUnsuccessfully(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        KafkaHelper.loadKafkaConfig(vertx, "src/test/resources/kafka1.properties").onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.failed());
                checkpoint.flag();
            });
        });
    }
}
