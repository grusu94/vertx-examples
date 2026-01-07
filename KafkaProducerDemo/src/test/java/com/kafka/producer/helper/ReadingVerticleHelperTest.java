package com.kafka.producer.helper;

import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.junit5.Checkpoint;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;


@ExtendWith(VertxExtension.class)
public class ReadingVerticleHelperTest {

//    @BeforeEach
//    @DisplayName("Deploy ReadingVerticle verticle")
//    public void prepare(Vertx vertx, VertxTestContext vertxTestContext) {
//        vertx.deployVerticle(new ReadingVerticle(), vertxTestContext.completing());
//    }

    @Test
    @DisplayName("Check file content succeeding")
    public void checkFileContentSucceeding(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        ReadingVerticleHelper rvh = new ReadingVerticleHelper();

//        vertxTestContext.assertComplete(rvh.getFileContent(vertx, "src/test/resources/inputFile.txt")).onComplete(res -> {
//            Assertions.assertTrue(res.result().length() != 0);
//            checkpoint.flag();
//        });

        rvh.getFileContent(vertx, "src/test/resources/inputFile.txt").onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.succeeded());
                Assertions.assertNotEquals(0, ar.result().length());
                checkpoint.flag();
            });
        });
    }

    @Test
    @DisplayName("Check file content failing")
    public void checkFileContentFailing(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        ReadingVerticleHelper rvh = new ReadingVerticleHelper();
        rvh.getFileContent(vertx, "src/test/resources/inputFile1.txt").onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.failed());
                checkpoint.flag();
            });
        });
    }

    @Test
    @DisplayName("Check lines from buffer")
    public void checkLinesFromBuffer(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        ReadingVerticleHelper rvh = new ReadingVerticleHelper();
        Buffer buffer = Buffer.buffer();
        buffer.appendString("andrei22, Popescu, Andrei, 22, romana\n");
        buffer.appendString("luci33, Ionescu, Lucian, 33, italiana\n");
        rvh.getLinesFromBuffer(buffer).onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.succeeded());
                Assertions.assertEquals(2, ar.result().size());
                checkpoint.flag();
            });
        });
    }

    @Test
    @DisplayName("Check list of users succeeding")
    public void checkListOfUsersSucceeding(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        ReadingVerticleHelper rvh = new ReadingVerticleHelper();
        rvh.getListUsers(vertx, "src/test/resources/inputFile.txt").onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.succeeded());
                Assertions.assertEquals(5, ar.result().size());
                checkpoint.flag();
            });
        });
    }

    @Test
    @DisplayName("Check list of users failing")
    public void checkListOfUsersFailing(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        ReadingVerticleHelper rvh = new ReadingVerticleHelper();
        rvh.getListUsers(vertx, "src/test/resources/inputFile1.txt").onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.failed());
                checkpoint.flag();
            });
        });
    }
}
