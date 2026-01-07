package com.kafka.producer.helper;

import com.kafka.producer.model.User;
import io.vertx.core.Future;
import io.vertx.core.Promise;

public class ValidationHelper {

    public static Future<User> validateUsernameLowercase (User user) {
        Promise<User> promise = Promise.promise();
        if (user == null) {
            promise.fail("User object is null!");
            return promise.future();
        }

        String username = user.getUsername();
        if (username != null) {
            if (Character.isLowerCase(username.charAt(0))){
                promise.complete(user);
            } else {
                promise.fail("Username not valid! It should start with lowercase");
            }
        } else {
            promise.fail("Username not present!");
        }
        return promise.future();
    }

    public static Future<User> validateAgeGreaterThan18 (User user) {
        Promise<User> promise = Promise.promise();
        if (user == null) {
            promise.fail("User object is null!");
            return promise.future();
        }

        Integer age = user.getAge();
        if (age != null) {
            if (age > Constants.MIN_AGE) {
                promise.complete(user);
            } else {
                promise.fail("Age not valid! It should be greater than 18");
            }
        } else {
            promise.fail("Age not present!");
        }
        return promise.future();
    }
}
