
import io.vertx.rxjava.core.Vertx;
import io.vertx.rxjava.core.eventbus.Message;
import io.vertx.rxjava.core.eventbus.MessageConsumer;
import io.vertx.rxjava.core.eventbus.MessageProducer;
import rx.Observable;

import java.util.stream.IntStream;

public class SecondTestVerticle {

    public static void main(String[] args) {
        Vertx vertx = Vertx.vertx();
        MessageConsumer<String> consumer = vertx.eventBus().consumer("process");
        Observable<Message<String>> observable = consumer.toObservable();

        observable.subscribe(SecondTestVerticle::doSomething);
        consumer.completionHandler(completedConsumer -> createProducer(vertx));
    }

    private static void doSomething(Message<String> msg) {
        System.out.println("Get the message: " + msg.body());
        Vertx vertx = Vertx.currentContext().owner();
        vertx.setTimer(2000, handler -> System.out.println("Done processing"));
    }

    private static void createProducer(Vertx vertx) {
        IntStream.range(0, 1000).forEach(i -> sendMessage(vertx, i));
    }

    private static void sendMessage(Vertx vertx, Integer i) {
        MessageProducer<String> messageProducer = vertx.eventBus().sender("process");
        messageProducer.write(String.valueOf(i));
    }
}
