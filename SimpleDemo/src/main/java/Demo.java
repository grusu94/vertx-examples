import io.netty.handler.codec.http.HttpHeaders;
import io.vertx.core.Context;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.MultiMap;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.http.impl.HeadersAdaptor;

public class Demo {
    public static void main(String[] args) {
        Vertx vertx = Vertx.vertx();
        DeploymentOptions dp = new DeploymentOptions().setInstances(1);
        vertx.deployVerticle("DummyVerticle", dp);
        vertx.deployVerticle(new HttpVerticle());

        Context context = vertx.getOrCreateContext();
        if (context.isEventLoopContext()) {
            System.out.println("Context attached to Event Loop");
        } else if (context.isWorkerContext()) {
            System.out.println("Context attached to Worker Thread");
        } else if (context.isMultiThreadedWorkerContext()) {
            System.out.println("Context attached to Worker Thread - multi threaded worker");
        } else if (! Context.isOnVertxThread()) {
            System.out.println("Context not attached to a thread managed by vert.x");
        }
        context.put("admin", "admin");

//        EventBus eb = vertx.eventBus();
//        eb.publish("topic.mytopic", "Sound check sound check");
//
//        MessageConsumer<String> consumer = eb.consumer("topic.mytopic");
//        consumer.completionHandler(res -> {
//            if (res.succeeded()) {
//                System.out.println("The handler registration has reached all nodes");
//            } else {
//                System.out.println("Registration failed!");
//            }
//        });
    }
}
