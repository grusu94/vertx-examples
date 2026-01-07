import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;

import java.util.function.BiFunction;
import java.util.stream.IntStream;

public class ThirdTestVerticle {

    private static final BiFunction<Message<?>, Future<Void>, Void> reply = ThirdTestVerticle::replyToSender;

    public static void main(String[] args) {
        Vertx vertx = Vertx.vertx();
        MessageConsumer<String> messageConsumer = vertx.eventBus().consumer("process");
        messageConsumer.handler(ThirdTestVerticle::processMessage);

        messageConsumer.completionHandler(completedConsumer -> createProducer(vertx));
    }

    private static void processMessage(Message<String> stringMessage) {
        System.out.println("Message received: " + stringMessage.body());
        Future<Void> future = heavyProcessing(stringMessage);
        reply.apply(stringMessage, future);
    }

    private static Future<Void> heavyProcessing (Message<?> message) {
        Promise<Void> outcome = Promise.promise();
//        Vertx vertx = Vertx.currentContext().owner();
//        vertx.setTimer(2000, handler -> System.out.println("Done processing"));

        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }

        if (message.body() != null) {
            outcome.complete();
        } else {
            outcome.fail("Error");
        }

        return outcome.future();
    }

    private static Void replyToSender(Message<?> message, Future<Void> future) {
        future.onComplete(result -> {
            if (result.succeeded()) {
                message.reply("OK!");
            } else {
                message.fail(1, result.cause().getMessage());
            }
        });
        return null;
    }

    private static void createProducer(Vertx vertx) {
        IntStream.range(0, 1000).forEach(i -> sendMessage(vertx, i));
    }

    private static void sendMessage(Vertx vertx, Integer i) {
        vertx.eventBus().request("process", String.valueOf(i), handler -> {
            if (handler.succeeded()) {
                System.out.println("Reply received for: " + i);
            } else {
                System.out.println("Reply failed: " + handler.cause().getCause());
            }
        });
    }
}
