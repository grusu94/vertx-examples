import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.MessageConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ProcessingVerticle extends AbstractVerticle {

    private final Logger LOGGER = LoggerFactory.getLogger(ProcessingVerticle.class);

    @Override
    public void start(Promise<Void> startPromise) throws Exception {
        final EventBus eventBus = vertx.eventBus();
        MessageConsumer<String> message = eventBus.consumer("message_topic");
        message.handler(res -> {
            String word = res.body();
            boolean result = isPalindrome(word);
            LOGGER.info("Is palindrome {}? {}", word, isPalindrome(word));
            res.reply(result);
        }).completionHandler(res -> {
            startPromise.complete();
        });
    }

    public static boolean isPalindrome(String input) {
        if (input == null || input.isEmpty()) {
            return true;
        }
        StringBuilder sb = new StringBuilder(input.length());
        for (int i = input.length() - 1; i >= 0; i--) {
            sb.append(input.charAt(i));
        }
        String reverse = sb.toString();

        return input.equals(reverse);

    }
}
