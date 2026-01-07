import io.vertx.core.Vertx;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.eventbus.MessageProducer;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.stream.IntStream;

public class FirstTestVerticle {
    private static final Integer SIZE = 12;
    private static final BlockingQueue<String> blockingQueue = new LinkedBlockingQueue<>(SIZE);
    private static MessageConsumer<String> consumer;

    public static void main(String[] args) {
        Vertx vertx = Vertx.vertx();
        consumer = vertx.eventBus().consumer("process");
        consumer.handler(h -> {
            if (blockingQueue.size() == SIZE-1) {
                consumer.pause();
            }
            try {
                blockingQueue.put(h.body());
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        });

        consumer.completionHandler(completedConsumer -> {
            createProducer(vertx);
            consumeQueue(vertx);
        });
    }

    private static void consumeQueue(Vertx vertx) {
        vertx.setPeriodic(500, handler -> {
            if (blockingQueue.isEmpty()) {
                consumer.resume();
            }
            try {
                System.out.println("Processing element: " + blockingQueue.take());
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        });
    }
    private static void createProducer(Vertx vertx) {
        IntStream.range(0, 1000).forEach(i -> sendMessage(vertx, i));
    }

    private static synchronized void sendMessage(Vertx vertx, Integer i) {
        MessageProducer<String> messageProducer = vertx.eventBus().sender("process");
        messageProducer.write(String.valueOf(i));
    }
}
