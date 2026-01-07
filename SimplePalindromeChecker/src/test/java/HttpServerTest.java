import io.vertx.core.Vertx;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.ext.web.client.WebClient;
import io.vertx.ext.web.codec.BodyCodec;
import io.vertx.junit5.Checkpoint;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(VertxExtension.class)
public class HttpServerTest {

    @BeforeEach
    @DisplayName("Deploy HttpServer verticle")
    public void prepare(Vertx vertx, VertxTestContext vertxTestContext) {
        vertx.deployVerticle(new HttpServerVerticle(), vertxTestContext.completing());
    }

    @Test
    @DisplayName("Check if http hello request returns 200 and message")
    public void httpHelloRequest(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint serverResponded = vertxTestContext.checkpoint();

        WebClient client = WebClient.create(vertx);
        client.get(8080, "localhost", "/hello")
                .as(BodyCodec.string())
                .send(vertxTestContext.succeeding(resp -> {
                    vertxTestContext.verify(() -> {
                        assertThat(resp.statusCode()).isEqualTo(200);
                        assertThat(resp.body()).contains("Hello world from Vert.x");
                        serverResponded.flag();
                   });
                }));
    }

    @Test
    @DisplayName("Check if http parameter request returns...")
    public void httpParameterRequest(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint serverResponded = vertxTestContext.checkpoint();

        //consumer
        final EventBus eventBus = vertx.eventBus();
        MessageConsumer<String> message = eventBus.consumer("message_topic");
        message.handler(res -> {
            res.reply(true);
        });

        WebClient client = WebClient.create(vertx);
        client.post(8080, "localhost", "/param/radar")
                .as(BodyCodec.string())
                .send(vertxTestContext.succeeding(resp -> {
                    vertxTestContext.verify(() -> {
                        assertThat(resp.statusCode()).isEqualTo(200);
                        assertThat(resp.body()).contains("radar");
                        serverResponded.flag();
                    });
                }));
    }
}
