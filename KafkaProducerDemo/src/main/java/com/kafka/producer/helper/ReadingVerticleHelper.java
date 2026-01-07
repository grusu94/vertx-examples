package com.kafka.producer.helper;

import com.kafka.producer.model.User;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.file.FileSystem;
import io.vertx.core.parsetools.RecordParser;

import java.util.ArrayList;
import java.util.List;

public class ReadingVerticleHelper {

    public Future<Buffer> getFileContent(Vertx vertx, String path) {
        Promise<Buffer> promise = Promise.promise();
        FileSystem vertxFileSystem = vertx.fileSystem();

        vertxFileSystem.readFile(path, res -> {
            if (res.succeeded()) {
                promise.complete(res.result());
            } else {
                promise.fail(res.cause().getMessage());
            }
        });

        return promise.future();
    }

    public Future<List<String>> getLinesFromBuffer(Buffer buffer) {
        Promise<List<String>> promise = Promise.promise();
        List<String> list = new ArrayList<>();

        RecordParser recordParser = RecordParser.newDelimited("\n", h -> {
            list.add(h.toString());
        });
        recordParser.handle(buffer);
        promise.complete(list);

        return promise.future();
    }

    private Future<List<User>> getListUsers(List<String> strings) {
        Promise<List<User>> promise = Promise.promise();
        List<User> list = new ArrayList<>();
        for(String row: strings) {
            String trimmed = row.replaceAll("\\s+","");
            String[] tokens = trimmed.split(",");
            list.add(new User(tokens[0], tokens[1], tokens[2], Integer.valueOf(tokens[3]), tokens[4]));
        }
        promise.complete(list);
        return promise.future();
    }

    public Future<List<User>> getListUsers(Vertx vertx, String path) {
        Promise<List<User>> promise = Promise.promise();
        Future<Buffer> fileContent = getFileContent(vertx, path);

        fileContent
                .compose(this::getLinesFromBuffer)
                .compose(this::getListUsers)
                .onComplete(ar -> {
                    if (ar.succeeded()) {
                        promise.complete(ar.result());
                    } else {
                        promise.fail(ar.cause().getMessage());
                    }
                });
        return promise.future();
    }
}