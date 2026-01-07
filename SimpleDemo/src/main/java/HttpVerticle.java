import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.http.HttpServer;

public class HttpVerticle extends AbstractVerticle {
    HttpServer httpServer;
    @Override
    public void start(Promise<Void> startPromise) throws Exception {
        httpServer = vertx
                .createHttpServer()
                .requestHandler(httpServerRequest -> {
                    httpServerRequest.response().putHeader("content-type", "text/plain")
                            .end("Hello from Vert.x!");
        });

        httpServer.listen(8080, httpServerAsyncResult -> {
            if (httpServerAsyncResult.succeeded()) {
                startPromise.complete();
            } else {
                startPromise.fail(httpServerAsyncResult.cause());
            }
        });
    }
}
