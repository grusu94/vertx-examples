package com.kafka.consumer.verticles;

import com.kafka.consumer.verticle.HttpServerVerticle;
import io.vertx.core.Vertx;
import io.vertx.core.http.*;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.client.WebClient;
import io.vertx.ext.web.codec.BodyCodec;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(VertxExtension.class)
public class HttpServerVerticleTestV2 {

    WebClient client;
    Integer port = 8081;

    @BeforeEach
    @DisplayName("Deploy HttpServerVerticle")
    void setup(Vertx vertx, VertxTestContext testContext) {
        vertx.deployVerticle(new HttpServerVerticle(), testContext.succeeding(id -> testContext.completeNow()));
        this.client = WebClient.create(vertx);
    }

    @Test
    @DisplayName("Check that the response is 200 and contains macron12")
    void testGetAll(Vertx vertx, VertxTestContext testContext) {

        client.request(HttpMethod.GET, port,"localhost", "/api/v2/users")
                .as(BodyCodec.string())
                .send(testContext.succeeding(resp -> {
                    testContext.verify(() -> {
                        Assertions.assertEquals(200, resp.statusCode());
                        Assertions.assertTrue(resp.body().contains("macron12"));
                        testContext.completeNow();
                    });
                }));
    }

    @Test
    @DisplayName("Check that the response is 200 and contains luci24")
    void testGetExistingUser(Vertx vertx, VertxTestContext testContext) {

        client.request(HttpMethod.GET, port,"localhost", "/api/v2/users/luci24")
                .as(BodyCodec.string())
                .send(testContext.succeeding(resp -> {
                    testContext.verify(() -> {
                        Assertions.assertEquals(200, resp.statusCode());
                        Assertions.assertTrue(resp.body().contains("luci24"));
                        testContext.completeNow();
                    });
                }));
    }

    @Test
    @DisplayName("Check that the response is 404 and not contains mircea91")
    void testGetNonExistingUser(Vertx vertx, VertxTestContext testContext) {

        client.request(HttpMethod.GET, port,"localhost", "/api/v2/users/mircea91")
                .as(BodyCodec.string())
                .send(testContext.succeeding(resp -> {
                    testContext.verify(() -> {
                        Assertions.assertEquals(404, resp.statusCode());
                        Assertions.assertTrue(resp.body().contains("Username not found!"));
                        testContext.completeNow();
                    });
                }));
    }

    @Test
    @DisplayName("Check that the response is 201 and contains mihai")
    void testSaveUser(Vertx vertx, VertxTestContext testContext) {

        client.request(HttpMethod.POST, port,"localhost", "/api/v2/user")
                .as(BodyCodec.string())
                .sendJsonObject(new JsonObject().put("username", "mihai")
                        .put("lastname", "Rodman")
                        .put("firstname", "Andrei")
                        .put("age", "22")
                        .put("nationality", "RO"), testContext.succeeding(resp -> {
                    testContext.verify(() -> {
                        Assertions.assertEquals(201, resp.statusCode());
                        Assertions.assertTrue(resp.body().contains("andrei1"));
                        testContext.completeNow();
                    });
                }));
    }

    @Test
    @DisplayName("Check that the response is 500")
    void testSaveExistingUser(Vertx vertx, VertxTestContext testContext) {

        client.request(HttpMethod.POST, port,"localhost", "/api/v2/user")
                .as(BodyCodec.string())
                .sendJsonObject(new JsonObject().put("username", "luci24")
                        .put("lastname", "Hahaha")
                        .put("firstname", "Luci")
                        .put("age", "45")
                        .put("nationality", "RO"), testContext.succeeding(resp -> {
                    testContext.verify(() -> {
                        Assertions.assertEquals(500, resp.statusCode());
                        Assertions.assertTrue(resp.body().contains("violates unique constraint"));
                        testContext.completeNow();
                    });
                }));
    }

    @Test
    @DisplayName("Check that the response is 204")
    void testUpdateExistingUser(Vertx vertx, VertxTestContext testContext) {

        client.request(HttpMethod.PUT, port,"localhost", "/api/v2/users/andrei1")
                .as(BodyCodec.string())
                .sendJsonObject(new JsonObject()
                        .put("lastname", "Cube")
                        .put("firstname", "Andrr")
                        .put("age", "33")
                        .put("nationality", "RO"), testContext.succeeding(resp -> {
                    testContext.verify(() -> {
                        Assertions.assertEquals(204, resp.statusCode());
                        testContext.completeNow();
                    });
                }));
    }

    @Test
    @DisplayName("Check that the response is 500")
    void testUpdateNonExistingUser(Vertx vertx, VertxTestContext testContext) {

        client.request(HttpMethod.PUT, port,"localhost", "/api/v2/users/andrei111")
                .as(BodyCodec.string())
                .sendJsonObject(new JsonObject()
                        .put("lastname", "Cube")
                        .put("firstname", "Andrr")
                        .put("age", "33")
                        .put("nationality", "RO"), testContext.succeeding(resp -> {
                    testContext.verify(() -> {
                        Assertions.assertEquals(500, resp.statusCode());
                        Assertions.assertTrue(resp.body().contains("Username not found!"));
                        testContext.completeNow();
                    });
                }));
    }

    @Test
    @DisplayName("Check that the response is 204")
    void testDeleteExistingUser(Vertx vertx, VertxTestContext testContext) {

        client.request(HttpMethod.DELETE, port,"localhost", "/api/v2/users/andrei2")
                .as(BodyCodec.string())
                .send(testContext.succeeding(resp -> {
                    testContext.verify(() -> {
                        Assertions.assertEquals(204, resp.statusCode());
                        testContext.completeNow();
                    });
                }));
    }

    @AfterEach
    @DisplayName("Check that the verticle is still there")
    void lastChecks(Vertx vertx) {
        Assertions.assertEquals(1, vertx.deploymentIDs().size());
    }
}
