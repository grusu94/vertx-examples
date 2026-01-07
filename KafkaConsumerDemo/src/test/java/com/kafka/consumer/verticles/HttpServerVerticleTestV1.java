package com.kafka.consumer.verticles;

import com.kafka.consumer.verticle.HttpServerVerticle;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.client.WebClient;
import io.vertx.ext.web.codec.BodyCodec;
import io.vertx.junit5.Checkpoint;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(VertxExtension.class)
public class HttpServerVerticleTestV1 {

    Integer port = 8081;

    @BeforeEach
    @DisplayName("Deploy HttpServer verticle")
    public void prepare(Vertx vertx, VertxTestContext vertxTestContext) {
        vertx.deployVerticle(new HttpServerVerticle(), vertxTestContext.completing());
    }

    @Test
    @DisplayName("Check if get http request returns 200 and users")
    public void httpGetAllUsersRequest(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint serverResponded = vertxTestContext.checkpoint();

        WebClient client = WebClient.create(vertx);
        client.get(port, "localhost", "/api/v1/users")
                .as(BodyCodec.string())
                .send(vertxTestContext.succeeding(resp -> {
                    vertxTestContext.verify(() -> {
                        Assertions.assertEquals(200, resp.statusCode());
                        Assertions.assertTrue(resp.body().contains("luci24"));
                        serverResponded.flag();
                    });
                }));
    }

    @Test
    @DisplayName("Check if get http request returns 200 and user")
    public void httpGetUserRequest(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint serverResponded = vertxTestContext.checkpoint();

        WebClient client = WebClient.create(vertx);
        client.get(port, "localhost", "/api/v1/users/luci24")
                .as(BodyCodec.string())
                .send(vertxTestContext.succeeding(resp -> {
                    vertxTestContext.verify(() -> {
                        Assertions.assertEquals(200, resp.statusCode());
                        Assertions.assertTrue(resp.body().contains("Lucian"));
                        serverResponded.flag();
                    });
                }));
    }

    @Test
    @DisplayName("Check if get http request returns 404 and error message")
    public void httpGetUserRequestFailed(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint serverResponded = vertxTestContext.checkpoint();

        WebClient client = WebClient.create(vertx);
        client.get(port, "localhost", "/api/v1/users/cristian")
                .as(BodyCodec.string())
                .send(vertxTestContext.succeeding(resp -> {
                    vertxTestContext.verify(() -> {
                        Assertions.assertEquals(404, resp.statusCode());
                        Assertions.assertTrue(resp.body().contains("Error in retrieving user from file:"));
                        serverResponded.flag();
                    });
                }));
    }

    @Test
    @DisplayName("Check if post http request returns 201 and user")
    public void httpPostUserRequest(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint serverResponded = vertxTestContext.checkpoint(1);

        WebClient client = WebClient.create(vertx);
        client.post(port, "localhost", "/api/v1/user")
                .as(BodyCodec.string())
                .sendJsonObject(new JsonObject().put("username", "andrei1")
                                .put("lastname", "Rodman")
                                .put("firstname", "Andrei")
                                .put("age", "22")
                                .put("nationality", "RO")
                        , vertxTestContext.succeeding(resp -> {
                    vertxTestContext.verify(() -> {
                        Assertions.assertEquals(201, resp.statusCode());
                        Assertions.assertTrue(resp.body().contains("andrei1"));
                        serverResponded.flag();
                    });
                }));
    }

    @Test
    @DisplayName("Check if delete http request returns 200 + user deleted")
    public void httpDeleteUserRequestSuccessfully(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint serverResponded = vertxTestContext.checkpoint(1);

        WebClient client = WebClient.create(vertx);
        client.delete(port, "localhost", "/api/v1/users/julien23")
                .as(BodyCodec.string())
                .send(vertxTestContext.succeeding(resp -> {
                            vertxTestContext.verify(() -> {
                                Assertions.assertEquals(200, resp.statusCode());
                                Assertions.assertTrue(resp.body().contains("User deleted successfully!"));
                                serverResponded.flag();
                            });
                        }));
    }

    @Test
    @DisplayName("Check if delete http request returns 404 + no user found")
    public void httpDeleteUserRequestNotPresent(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint serverResponded = vertxTestContext.checkpoint(1);

        WebClient client = WebClient.create(vertx);
        client.delete(port, "localhost", "/api/v1/users/aaaaaa")
                .as(BodyCodec.string())
                .send(vertxTestContext.succeeding(resp -> {
                    vertxTestContext.verify(() -> {
                        Assertions.assertEquals(404, resp.statusCode());
                        Assertions.assertTrue(resp.body().contains("User not found!"));
                        serverResponded.flag();
                    });
                }));
    }

    @Test
    @DisplayName("Check if update http request returns 200 + user updated")
    public void httpUpdateUserRequest(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint serverResponded = vertxTestContext.checkpoint(1);

        WebClient client = WebClient.create(vertx);
        client.put(port, "localhost", "/api/v1/users/andrei1")
                .as(BodyCodec.string())
                .sendJsonObject(new JsonObject().put("username", "andrei1")
                        .put("lastname", "Rodman")
                        .put("firstname", "Andrei")
                        .put("age", "22")
                        .put("nationality", "RO"), vertxTestContext.succeeding(resp -> {
                    vertxTestContext.verify(() -> {
                        Assertions.assertEquals(200, resp.statusCode());
                        Assertions.assertTrue(resp.body().contains("User updated successfully!"));
                        serverResponded.flag();
                    });
                }));
    }

    @Test
    @DisplayName("Check if update http request returns 404 + user not found")
    public void httpUpdateUserRequestUnsuccessfully(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint serverResponded = vertxTestContext.checkpoint(1);

        WebClient client = WebClient.create(vertx);
        client.put(port, "localhost", "/api/v1/users/andrei1")
                .as(BodyCodec.string())
                .sendJsonObject(new JsonObject().put("username", "andrei1")
                        .put("lastname", "Rodman")
                        .put("firstname", "Andrei")
                        .put("age", "22")
                        .put("nationality", "RO"), vertxTestContext.succeeding(resp -> {
                    vertxTestContext.verify(() -> {
                        Assertions.assertEquals(200, resp.statusCode());
                        Assertions.assertTrue(resp.body().contains("User updated successfully!"));
                        serverResponded.flag();
                    });
                }));
    }
}