package com.kafka.consumer.verticle;

import com.kafka.consumer.helper.Constants;
import com.kafka.consumer.helper.FileHelper;
import com.kafka.consumer.helper.UsersHandler;
import com.kafka.consumer.model.User;
import com.kafka.consumer.repository.Repository;
import com.kafka.consumer.repository.UserRepository;
import io.vertx.config.ConfigRetriever;
import io.vertx.config.ConfigRetrieverOptions;
import io.vertx.config.ConfigStoreOptions;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.http.HttpServer;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.handler.BodyHandler;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.pgclient.PgPool;
import io.vertx.sqlclient.PoolOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class HttpServerVerticle extends AbstractVerticle {

    private static final Logger LOGGER = LoggerFactory.getLogger(HttpServerVerticle.class);
    private final Integer port = 8081;

    @Override
    public void start(Promise<Void> startPromise) {
        HttpServer httpServer = vertx.createHttpServer();
        ConfigRetriever configRetriever = getConfig(Constants.POSTGRES_PROPERTIES_PATH);
        configRetriever.getConfig(json -> {
            JsonObject jsonObject = json.result();

            PgPool pgPool = pgPool(jsonObject);
            Repository<User> userRepository = UserRepository.create(pgPool);
            FileHelper fileHelper = new FileHelper(Constants.FILE_OUTPUT_PATH);
            UsersHandler usersHandler = UsersHandler.create(userRepository, fileHelper);
            Router router = routes(usersHandler);
            httpServer.requestHandler(router).listen(port, response -> {
                if (response.succeeded()) {
                    LOGGER.info("Server started successfully!");
                    startPromise.complete();
                } else {
                    LOGGER.info("Server starting failed! {}", response.cause().getMessage());
                    startPromise.fail(response.cause());
                }
            });
        });
    }

    private Router routes (UsersHandler usersHandler) {
        Router router = Router.router(vertx);

        router.get("/api/v1/users").handler(usersHandler::allFromFile);
        router.get("/api/v1/users/:username").handler(usersHandler::getFromFile);
        router.route("/api/v1/user*").handler(BodyHandler.create());
        router.post("/api/v1/user").handler(usersHandler::saveToFile);
        router.delete("/api/v1/users/:username").handler(usersHandler::deleteFromFile);
        router.put("/api/v1/users/:username").handler(usersHandler::updateToFile);

        router.get("/api/v2/users").produces("application/json").handler(usersHandler::all);
        router.get("/api/v2/users/:username").produces("application/json)").handler(usersHandler::get);
        router.post("/api/v2/user").consumes("application/json").handler(BodyHandler.create()).handler(usersHandler::save);
        router.delete("/api/v2/users/:username").produces("application/json)").handler(usersHandler::delete);
        router.put("/api/v2/users/:username").consumes("application/json").handler(BodyHandler.create()).handler(usersHandler::update);

        return router;
    }

    private ConfigRetriever getConfig(String path) {
        ConfigStoreOptions configStoreOptions = new ConfigStoreOptions()
                .setType("file")
                .setFormat("properties")
                .setConfig(new JsonObject().put("path", path));
        ConfigRetrieverOptions configRetrieverOptions = new ConfigRetrieverOptions()
                .addStore(configStoreOptions);
        return ConfigRetriever.create(vertx, configRetrieverOptions);
    }

    private PgPool pgPool(JsonObject jsonObject) {
        PgConnectOptions connectOptions = new PgConnectOptions()
                .setPort(jsonObject.getDouble("port").intValue())
                .setHost(jsonObject.getString("host"))
                .setDatabase(jsonObject.getString("database"))
                .setUser(jsonObject.getString("user"))
                .setPassword(jsonObject.getString("password"));

        PoolOptions poolOptions = new PoolOptions().setMaxSize(jsonObject.getDouble("poolMaxSize").intValue());
        return PgPool.pool(vertx, connectOptions, poolOptions);
    }
}
