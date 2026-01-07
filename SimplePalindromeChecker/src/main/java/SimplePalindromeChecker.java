import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;

public class SimplePalindromeChecker extends AbstractVerticle {

    @Override
    public void start(Promise<Void> startPromise) throws Exception {
        vertx.deployVerticle(new HttpServerVerticle());
        vertx.deployVerticle(new ProcessingVerticle());
        startPromise.complete();
    }
}