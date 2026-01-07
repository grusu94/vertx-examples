
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.eventbus.MessageProducer;

import java.util.stream.IntStream;

public class ForthTestVerticle {

    public static void main(String[] args) {
        Vertx vertx = Vertx.vertx();
        MessageConsumer<String> consumer = vertx.eventBus().consumer("process");
        consumer.handler(h -> {
            consumer.pause();
            System.out.println("Receiving: " + h.body());
            vertx.setTimer(2000, timer -> {
                consumer.resume();
            });
        });
        consumer.completionHandler(completedConsumer -> createProducer(vertx));
    }

    private static void createProducer(Vertx vertx) {
        IntStream.range(0, 1000).parallel().forEach(i -> sendMessage(vertx, i));
    }

    private synchronized static void sendMessage(Vertx vertx, Integer i) {
        MessageProducer<String> messageProducer = vertx.eventBus().sender("process");
        messageProducer.write(String.valueOf(i));
    }
}
