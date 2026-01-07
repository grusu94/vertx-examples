import com.kafka.producer.verticle.KafkaVerticle;
import com.kafka.producer.verticle.ReadingVerticle;
import com.kafka.producer.verticle.ValidatingVerticle;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KafkaProducerDemo extends AbstractVerticle {
    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaProducerDemo.class);
    @Override
    public void start(Promise<Void> startPromise) {
        vertx.deployVerticle(new KafkaVerticle(), kv -> {
            if (kv.failed()) {
                LOGGER.error("Unable to retrieve application configuration: {}", kv.cause().getMessage());
                startPromise.fail(kv.cause());
                return;
            }
            vertx.deployVerticle(new ValidatingVerticle(), vv -> {
                if (vv.failed()) {
                    LOGGER.error("Unable to retrieve application configuration: {}", vv.cause().getMessage());
                    startPromise.fail(vv.cause());
                    return;
                }
                vertx.deployVerticle(new ReadingVerticle(), rv -> {
                    if (rv.failed()) {
                        LOGGER.error("Unable to retrieve application configuration: {}", rv.cause().getMessage());
                        startPromise.fail(rv.cause());
                        return;
                    }
                    LOGGER.info("Successfully bootstrapped application.");
                    startPromise.complete();
                });
            });
        });
    }
}