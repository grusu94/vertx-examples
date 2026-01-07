import io.vertx.core.*;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.file.FileProps;
import io.vertx.core.file.FileSystem;
import io.vertx.core.http.HttpServer;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import org.javatuples.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class HttpServerVerticle extends AbstractVerticle {

    private final Logger LOGGER = LoggerFactory.getLogger(HttpServerVerticle.class);
    private HttpServer httpServer;
    private Pair<Long, String> pair = new Pair<>(0L, null);

    @Override
    public void start(Promise<Void> startPromise) {

        httpServer = vertx.createHttpServer();

        Router router = Router.router(vertx);
        router.get("/hello").handler(ctx -> {
            showMessageToContext(ctx, 200, "Hello world from Vert.x");
        });

        router.get("/file").handler(ctx -> {
            final String path = "file.json";
            System.out.println(pair);
            final Future<FileProps> props = getProps(vertx, path);
            props.onComplete(res -> {
                if (res.succeeded()) {
                    Long time = res.result().lastModifiedTime();
                    if (pair.getValue0().equals(time)) {
                        showMessageToContext(ctx, 200, pair.getValue1());
                    } else {
                        final Future<String> future = getContent(vertx, path, time);
                        future.onComplete(result -> {
                            if (result.succeeded()) {
                                showMessageToContext(ctx, 200, result.result());
                            } else {
                                showMessageToContext(ctx, 404, result.cause().getMessage());
                            }
                        });
                    }
                } else {
                    showMessageToContext(ctx, 404, res.cause().getMessage());
                }
            });
        });

        router.post("/param/:parameter").handler(this::sendMessage);

        httpServer.requestHandler(router).listen(8080, response -> {
            if (response.succeeded()) {
                LOGGER.info("Server started successfully!");
                startPromise.complete();
            } else {
                LOGGER.info("Server starting failed! {}", response.cause().getMessage());
                startPromise.fail(response.cause());
            }
        });
    }

    private void showMessageToContext(RoutingContext rtx, int status, String message) {
        rtx
                .response()
                .putHeader("content-type", "text/plain")
                .setStatusCode(status)
                .end(message);
    };

    private void sendMessage(RoutingContext routingContext) {
        final EventBus eventBus = vertx.eventBus();
        final String message = routingContext.request().getParam("parameter");
        eventBus.request("message_topic", message, ar -> {
            if (ar.succeeded()) {
                routingContext.response().end("Is " + message + " a palindrome? " + ar.result().body());
            }
        });
    }

    private Future<FileProps> getProps(Vertx vertx, String path) {
        Promise<FileProps> promise = Promise.promise();
        FileSystem fs = vertx.fileSystem();
        fs.props(path, res -> {
            if (res.succeeded()) {
                promise.complete(res.result());
            } else {
                promise.fail(res.cause().getMessage());
            }
        });
        return promise.future();
    }

    private Future<String> getContent(Vertx vertx, String path, Long time) {
        Promise<String> promise = Promise.promise();
        FileSystem vertxFileSystem = vertx.fileSystem();

        vertxFileSystem.readFile(path, res -> {
            if (res.succeeded()) {
                String content = String.valueOf(res.result());
                pair = new Pair<>(time, content);
                promise.complete(content);
            } else {
                promise.fail(res.cause().getMessage());
            }
        });

        return promise.future();
    }

}
