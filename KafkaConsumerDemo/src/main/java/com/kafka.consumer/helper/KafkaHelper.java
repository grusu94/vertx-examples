package com.kafka.consumer.helper;

import io.vertx.config.ConfigRetriever;
import io.vertx.config.ConfigRetrieverOptions;
import io.vertx.config.ConfigStoreOptions;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.function.Function;

public class KafkaHelper {

    public static Future<JsonObject> loadKafkaConfig(Vertx vertx, String properties) {
        Promise<JsonObject> promise = Promise.promise();
        Path propertiesPath = Paths.get(properties);
        Path propertiesCompletePath = Files.isDirectory(propertiesPath) ? propertiesPath.resolve(Constants.KAFKA_PROPERTIES_PATH) : propertiesPath;
        ConfigRetriever configRetriever =  ConfigRetriever.create(vertx,
                new ConfigRetrieverOptions().addStore(
                        new ConfigStoreOptions()
                                .setType("file")
                                .setFormat("properties")
                                .setConfig(new JsonObject().put("path", propertiesCompletePath.toString()).put("raw-data", true)))).setConfigurationProcessor(configurationProcessor());

        configRetriever.getConfig(res -> {
            if (res.succeeded()) {
                promise.complete(res.result());
            } else {
                promise.fail(res.cause().getMessage());
            }
        });
        return promise.future();
    }

    private static Function<JsonObject, JsonObject> configurationProcessor() {
        return (properties) -> {
            JsonObject kafkaConfig = new JsonObject();
            properties.forEach(entry -> {
                String key = entry.getKey();
                String value = entry.getValue().toString();
                kafkaConfig.put(key, value);
            });
            return kafkaConfig;
        };
    }
}
