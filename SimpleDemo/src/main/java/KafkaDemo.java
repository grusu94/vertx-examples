import io.vertx.core.Vertx;

public class KafkaDemo {
    public static void main(String[] args) {
        Vertx vertx = Vertx.vertx();
        vertx.deployVerticle(new KafkaProd());
        vertx.deployVerticle(new KafkaCons());
    }
}
