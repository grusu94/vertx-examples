import io.vertx.core.Vertx;

public class PgDemo {
    public static void main(String[] args) {
        Vertx vertx = Vertx.vertx();
        vertx.deployVerticle(new Pg());
    }
}
