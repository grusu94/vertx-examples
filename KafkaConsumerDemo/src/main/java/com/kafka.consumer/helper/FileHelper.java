package com.kafka.consumer.helper;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.file.AsyncFile;
import io.vertx.core.file.FileProps;
import io.vertx.core.file.FileSystem;
import io.vertx.core.file.OpenOptions;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class FileHelper {
    private static final Logger LOGGER = LoggerFactory.getLogger(FileHelper.class.getName());

    private String path;
    public FileHelper(String path) {
        this.path = path;
    }

    public Future<String> truncateFile(Vertx vertx) {
        Promise<String> promise = Promise.promise();
        vertx.fileSystem().truncate(path, 0, ar -> {
            if (ar.succeeded()) {
                promise.complete("Truncated succesfully");
                LOGGER.debug("File truncated succesfully");
            } else {
                promise.fail(ar.cause().getMessage());
                LOGGER.debug("There was a problem in the processing of truncating");
            }
        });
        return promise.future();
    }

    public Future<String> writeToFile(Vertx vertx, JsonArray jsonArray) {
        Promise<String> promise = Promise.promise();
        vertx.fileSystem().open(path, new OpenOptions(), ar -> {
            if (ar.succeeded()) {
                AsyncFile ws = ar.result();
                Buffer chunk = Buffer.buffer(String.valueOf(jsonArray));
                ws.write(chunk);
                promise.complete();
            } else {
                LOGGER.debug("Could not open file");
                promise.fail(ar.cause().getMessage());
            }
        });
        return promise.future();
    }

    public Future<JsonArray> getAllUsers(Vertx vertx) {
        Promise<JsonArray> promise = Promise.promise();
        FileSystem vertxFileSystem = vertx.fileSystem();

        vertxFileSystem.readFile(path, res -> {
            if (res.succeeded()) {
                final String result = res.result().toString();
                if ("".equals(result)) {
                    promise.fail("No content in the file: " + path);
                    return;
                }
                JsonArray content = new JsonArray(result);
                promise.complete(content);
            } else {
                promise.fail(res.cause().getMessage());
            }
        });

        return promise.future();
    }

    public Future<String> getUser(JsonArray json, String username) {
        Promise<String> promise = Promise.promise();

        JsonObject object = null;
        for (int i = 0; i < json.size(); i++) {
            if (json.getJsonObject(i).containsKey(username)){
                object = json.getJsonObject(i);
                break;
            }
        }

        if (object != null) {
            promise.complete(object.toString());
        } else {
            promise.fail("Username " + username + " not found in the file");
        }

        return promise.future();
    }

    public Future<FileProps> getFileProps(Vertx vertx) {
        Promise<FileProps> promise = Promise.promise();
        FileSystem vertxFileSystem = vertx.fileSystem();
        vertxFileSystem.props(path, res -> {
            FileProps props = res.result();
            promise.complete(props);
        });

        return promise.future();
    }
}