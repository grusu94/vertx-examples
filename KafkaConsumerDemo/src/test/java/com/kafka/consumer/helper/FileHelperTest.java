package com.kafka.consumer.helper;

import com.kafka.consumer.model.User;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.junit5.Checkpoint;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

@ExtendWith(VertxExtension.class)
public class FileHelperTest {

    @Test
    @DisplayName("Check write to file successfully")
    public void writeToFileSuccessfully(Vertx vertx, VertxTestContext vertxTestContext) throws IOException {
        Path temp = Files.createTempFile("writeUser", ".json");
        FileHelper fileHelper = new FileHelper(temp.toString());

        Checkpoint checkpoint = vertxTestContext.checkpoint();
        User user = new User("luci24", "Ionescu", "Lucian", 33, "italiana");

        JsonObject userJson = JsonObject.mapFrom(user);
        JsonObject completeJson = new JsonObject().put(user.getUsername(), userJson);

        JsonArray jsonArray = new JsonArray();
        jsonArray.add(completeJson);
        fileHelper.writeToFile(vertx, jsonArray)
                .onComplete( ar -> {
                    vertxTestContext.verify(() -> {
                        Assertions.assertTrue(ar.succeeded());
                        checkpoint.flag();
                    });
                });
    }

    @Test
    @DisplayName("Check file content successfully")
    public void getFileContentSuccessfully(Vertx vertx, VertxTestContext vertxTestContext) throws IOException {
        Checkpoint checkpoint = vertxTestContext.checkpoint();

        Path temp = Files.createTempFile("users", ".json");
        FileHelper fileHelper = new FileHelper(temp.toString());

        User luci24 = new User("luci24", "Ionescu", "Lucian", 33, "italiana");
        User ion12 = new User("ion12", "Ionescu", "Ion", 22, "romana");

        JsonObject luci24Json = JsonObject.mapFrom(luci24);
        JsonObject luci24JsonComplete = new JsonObject().put(luci24.getUsername(), luci24Json);

        JsonObject ion12Json = JsonObject.mapFrom(ion12);
        JsonObject ion12JsonComplete = new JsonObject().put(ion12.getUsername(), ion12Json);

        JsonArray jsonArray = new JsonArray();
        jsonArray.add(luci24JsonComplete);
        jsonArray.add(ion12JsonComplete);

        fileHelper.writeToFile(vertx, jsonArray).onComplete(res -> {
            if (res.succeeded()) {
                fileHelper.getAllUsers(vertx)
                        .onComplete( ar -> {
                            vertxTestContext.verify(() -> {
                                Assertions.assertTrue(ar.succeeded());
                                Assertions.assertTrue(ar.result().getJsonObject(0).containsKey("luci24"));
                                checkpoint.flag();
                            });
                        });
            }
        });
    }

    @Test
    @DisplayName("Check file content unsuccessfully")
    public void getFileContentUnuccessfully(Vertx vertx, VertxTestContext vertxTestContext) throws IOException {
        Checkpoint checkpoint = vertxTestContext.checkpoint();

        Path temp = Files.createTempFile("users_failed", ".json");
        FileHelper fileHelper = new FileHelper(temp.toString());

        User luci24 = new User("luci24", "Ionescu", "Lucian", 33, "italiana");
        User ion12 = new User("ion12", "Ionescu", "Ion", 22, "romana");

        JsonObject luci24Json = JsonObject.mapFrom(luci24);
        JsonObject luci24JsonComplete = new JsonObject().put(luci24.getUsername(), luci24Json);

        JsonObject ion12Json = JsonObject.mapFrom(ion12);
        JsonObject ion12JsonComplete = new JsonObject().put(ion12.getUsername(), ion12Json);

        JsonArray jsonArray = new JsonArray();
        jsonArray.add(luci24JsonComplete);
        jsonArray.add(ion12JsonComplete);

        fileHelper.writeToFile(vertx, jsonArray).onComplete(res -> {
            if (res.succeeded()) {
                fileHelper.getAllUsers(vertx)
                        .onComplete( ar -> {
                            vertxTestContext.verify(() -> {
                                Assertions.assertTrue(ar.succeeded());
                                Assertions.assertFalse(ar.result().getJsonObject(0).containsKey("maradona"));
                                checkpoint.flag();
                            });
                        });
            }
        });
    }

    @Test
    @DisplayName("Check truncate file successfully")
    public void truncateFileSuccessfully(Vertx vertx, VertxTestContext vertxTestContext) throws IOException {
        Checkpoint checkpoint = vertxTestContext.checkpoint();

        Path temp = Files.createTempFile("truncate", ".json");
        FileHelper fileHelper = new FileHelper(temp.toString());

        User luci24 = new User("luci24", "Ionescu", "Lucian", 33, "italiana");
        User ion12 = new User("ion12", "Ionescu", "Ion", 22, "romana");

        JsonObject luci24Json = JsonObject.mapFrom(luci24);
        JsonObject luci24JsonComplete = new JsonObject().put(luci24.getUsername(), luci24Json);

        JsonObject ion12Json = JsonObject.mapFrom(ion12);
        JsonObject ion12JsonComplete = new JsonObject().put(ion12.getUsername(), ion12Json);

        JsonArray jsonArray = new JsonArray();
        jsonArray.add(luci24JsonComplete);
        jsonArray.add(ion12JsonComplete);

        fileHelper.writeToFile(vertx, jsonArray).onComplete(res -> {
            if (res.succeeded()) {
                fileHelper.truncateFile(vertx)
                        .onComplete( ar -> {
                            vertxTestContext.verify(() -> {
                                Assertions.assertTrue(ar.succeeded());
                                Assertions.assertEquals(ar.result(), "Truncated succesfully");
                                checkpoint.flag();
                            });
                        });
            }
        });
    }
}
