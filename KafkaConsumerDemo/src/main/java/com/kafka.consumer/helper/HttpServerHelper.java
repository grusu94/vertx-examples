package com.kafka.consumer.helper;

import io.vertx.ext.web.RoutingContext;

public class HttpServerHelper {
    public static void showMessageToPage(RoutingContext rtx, int status, String message) {
        rtx
                .response()
                .putHeader("content-type", "application/json")
                .setStatusCode(status)
                .end(message);
    };
}