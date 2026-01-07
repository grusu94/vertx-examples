import io.vertx.core.Vertx;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import static org.assertj.core.api.Assertions.*;

@ExtendWith(VertxExtension.class)
public class ProcessingTest {

    @BeforeEach
    @DisplayName("Deploy Processing verticle")
    public void prepare(Vertx vertx, VertxTestContext vertxTestContext) {
        vertx.deployVerticle(new ProcessingVerticle(), vertxTestContext.completing());
    }

    @Test
    @DisplayName("Check for eventBus message")
    public void checkForEventBus(Vertx vertx, VertxTestContext vertxTestContext) {
        EventBus eventBus = vertx.eventBus();
        eventBus.request("message_topic", "fotoliu", ar -> {
            if (ar.succeeded()) {
                assertThat(ar.result().body().equals(true));
                vertxTestContext.completeNow();
            }
        });
    }

    @Test
    @DisplayName("Check if it is a palindrome")
    public void checkPalindrome(Vertx vertx, VertxTestContext vertxTestContext) {
        EventBus eventBus = vertx.eventBus();
        eventBus.request("message_topic", "radar", ar -> {
            if (ar.succeeded()) {
                assertThat(ar.result().body().equals(true));
                vertxTestContext.completeNow();
            }
        });

        MessageConsumer<String> message = eventBus.consumer("message_topic");
        message.handler(res -> {
            assertThat(ProcessingVerticle.isPalindrome(res.body())).isTrue();
            vertxTestContext.completeNow();
        });
    }

    @Test
    @DisplayName("Check if it is not a palindrome")
    public void checkNotPalindrome(Vertx vertx, VertxTestContext vertxTestContext) {
        EventBus eventBus = vertx.eventBus();
        eventBus.request("message_topic", "masa", ar -> {
            if (ar.succeeded()) {
                assertThat(ar.result().body().equals(false));
                vertxTestContext.completeNow();
            }
        });
    }
}
