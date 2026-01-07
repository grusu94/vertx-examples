import io.vertx.core.Vertx;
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
public class IntegrationTest {

    @BeforeEach
    @DisplayName("Deploy HttpServer verticle")
    public void prepare(Vertx vertx, VertxTestContext vertxTestContext) {
        vertx.deployVerticle(new HttpServerVerticle(), vertxTestContext.completing());
        vertx.deployVerticle(new ProcessingVerticle(), vertxTestContext.completing());
    }

    @Test
    @DisplayName("Test if input is palindrome")
    public void isPalindrome(Vertx vertx, VertxTestContext vertxTestContext) {

        Checkpoint serverResponded = vertxTestContext.checkpoint(1);

        WebClient client = WebClient.create(vertx);
        client.post(8080, "localhost", "/param/radar")
                .as(BodyCodec.string())
                .send(vertxTestContext.succeeding(resp -> {
                    vertxTestContext.verify(() -> {
                        assertThat(resp.statusCode()).isEqualTo(200);
                        assertThat(resp.body()).contains("Is radar a palindrome? true");
                        serverResponded.flag();
                    });
                }));
    }

    @Test
    @DisplayName("Test content of file")
    public void contentFile(Vertx vertx, VertxTestContext vertxTestContext) {
        WebClient client = WebClient.create(vertx);
        client.get(8080, "localhost", "/file")
                .as(BodyCodec.string())
                .send(vertxTestContext.succeeding(resp -> {
                    vertxTestContext.verify(() -> {
                        assertThat(resp.statusCode()).isEqualTo(200);
                        assertThat(resp.body()).contains("\"c\": \"3aaaa\"");
                        vertxTestContext.completeNow();
                    });
                }));
    }
}
