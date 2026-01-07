import com.kafka.consumer.helper.Constants;
import com.kafka.consumer.helper.FileHelper;
import com.kafka.consumer.verticle.BusReceivingVerticle;
import com.kafka.consumer.verticle.HttpServerVerticle;
import com.kafka.consumer.verticle.KafkaReadingVerticle;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KafkaConsumerDemo extends AbstractVerticle {
    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaConsumerDemo.class);
    private FileHelper fileHelper = new FileHelper(Constants.FILE_OUTPUT_PATH);
    @Override
    public void start(Promise<Void> startPromise) {
        vertx.deployVerticle(new BusReceivingVerticle(fileHelper), br -> {
            if (br.failed()){
                LOGGER.error("Unable to bootstrap application {}", br.cause().getMessage());
                startPromise.fail(br.cause());
                return;
            }
            vertx.deployVerticle(new KafkaReadingVerticle(), kv -> {
                if (kv.failed()){
                    LOGGER.error("Unable to bootstrap application {}", kv.cause().getMessage());
                    startPromise.fail(kv.cause());
                    return;
                }
                vertx.deployVerticle(new HttpServerVerticle(), hv -> {
                    if (hv.failed()){
                        LOGGER.error("Unable to bootstrap application {}", hv.cause().getMessage());
                        startPromise.fail(hv.cause());
                        return;
                    }
                    LOGGER.info("Successfully bootstrapped application.");
                    startPromise.complete();
                });
            });
        });
    }
}