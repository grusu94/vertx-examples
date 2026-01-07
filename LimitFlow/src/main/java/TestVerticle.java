import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;

import java.util.stream.IntStream;

public class TestVerticle {

    private static Future<Void> future = Future.succeededFuture();

    public static void main(String[] args) {
        Vertx vertx = Vertx.vertx();
        vertx.eventBus().consumer("process", handler -> {
            System.out.println("Received message: " + handler.body());
            vertx.setTimer(2000, timer -> handler.reply("Received"));
        }).completionHandler(completedConsumer -> createProducer(vertx));
    }

    private static void createProducer(Vertx vertx) {
        //vertx.setPeriodic(500, handler -> future = future.compose(result -> sendMessage(vertx)));
        IntStream.range(0, 1000).forEach(i -> future = future.compose(result -> sendMessage(vertx)));
    }

    private static Future<Void> sendMessage(Vertx vertx) {
        Promise<Void> promise = Promise.promise();
        long millis = System.currentTimeMillis();
        vertx.eventBus().request("process", String.valueOf(millis), handler -> {
            if (handler.succeeded()) {
                System.out.println("reply received for: " + millis);
                promise.complete();
            } else {
                System.out.println("reply failed");
            }
        });
        return promise.future();
    }
}