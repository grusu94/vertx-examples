package com.kafka.producer.helper;

import com.kafka.producer.model.User;
import io.vertx.core.Vertx;
import io.vertx.junit5.Checkpoint;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(VertxExtension.class)
public class ValidationHelperTest {

    @Test
    @DisplayName("Validate user object should be not null")
    public void validateUserObjectNull(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        User user = null;
        ValidationHelper.validateUsernameLowercase(user).onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.failed());
                Assertions.assertEquals("User object is null!", ar.cause().getMessage());
                checkpoint.flag();
            });
        });
    }

    @Test
    @DisplayName("Validate username should be not null")
    public void validateUsernameNull(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        User user = new User(null, "Ionescu", "Lucian", 33, "italiana");;
        ValidationHelper.validateUsernameLowercase(user).onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.failed());
                Assertions.assertEquals("Username not present!", ar.cause().getMessage());
                checkpoint.flag();
            });
        });
    }

    @Test
    @DisplayName("Validate username should be lowercase succeeding")
    public void validateUsernameLowercaseSucceeding(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        User user = new User("luci33", "Ionescu", "Lucian", 33, "italiana");
        ValidationHelper.validateUsernameLowercase(user).onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.succeeded());
                Assertions.assertEquals("luci33", ar.result().getUsername());
                checkpoint.flag();
            });
        });
    }

    @Test
    @DisplayName("Validate username should be lowercase failling")
    public void validateUsernameLowercaseFailling(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        User user = new User("Luci33", "Ionescu", "Lucian", 33, "italiana");
        ValidationHelper.validateUsernameLowercase(user).onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.failed());
                Assertions.assertEquals("Username not valid! It should start with lowercase", ar.cause().getMessage());
                checkpoint.flag();
            });
        });
    }

    @Test
    @DisplayName("Validate user object should be not null2")
    public void validateUserObjectNull2(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        User user = null;
        ValidationHelper.validateAgeGreaterThan18(user).onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.failed());
                Assertions.assertEquals("User object is null!", ar.cause().getMessage());
                checkpoint.flag();
            });
        });
    }

    @Test
    @DisplayName("Validate age should be not null")
    public void validateAgeNull(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        User user = new User(null, "Ionescu", "Lucian", null, "italiana");;
        ValidationHelper.validateAgeGreaterThan18(user).onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.failed());
                Assertions.assertEquals("Age not present!", ar.cause().getMessage());
                checkpoint.flag();
            });
        });
    }

    @Test
    @DisplayName("Validate age should be greater than 18 succeeding")
    public void validateAgeGreater18Succeeding(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        User user = new User("luci33", "Ionescu", "Lucian", 33, "italiana");
        ValidationHelper.validateAgeGreaterThan18(user).onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.succeeded());
                Assertions.assertEquals(33, ar.result().getAge());
                checkpoint.flag();
            });
        });
    }

    @Test
    @DisplayName("Validate age should be greater than 18 failling")
    public void validateAgeLower18Failling(Vertx vertx, VertxTestContext vertxTestContext) {
        Checkpoint checkpoint = vertxTestContext.checkpoint();
        User user = new User("luci33", "Ionescu", "Lucian", 17, "italiana");
        ValidationHelper.validateAgeGreaterThan18(user).onComplete(ar -> {
            vertxTestContext.verify(() -> {
                Assertions.assertTrue(ar.failed());
                Assertions.assertEquals("Age not valid! It should be greater than 18", ar.cause().getMessage());
                checkpoint.flag();
            });
        });
    }
}
