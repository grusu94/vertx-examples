import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class DummyVerticle extends AbstractVerticle {

    @Override
    public void start(Promise<Void> startPromise) throws Exception {
        vertx.setTimer(2000, res -> {
            System.out.println("Timer");
            startPromise.complete();
        });
//        vertx.executeBlocking(promise -> {
//            try {
//                Thread.sleep(5000);
//            } catch (InterruptedException e) {
//                throw new RuntimeException(e);
//            }
//            String s = "Hahaha";
//            promise.complete(s);
//        }, res -> {
//            System.out.println("The result is: " + res.result());
//        });

//        long id = vertx.setPeriodic(1000, d -> {
//            System.out.println("And every second this is printed ");
//        });

        System.out.println("First this is printed");
    }
}
