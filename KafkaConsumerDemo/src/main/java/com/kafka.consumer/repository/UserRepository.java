package com.kafka.consumer.repository;

import com.kafka.consumer.helper.UsersHandler;
import com.kafka.consumer.model.User;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.pgclient.PgPool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.Tuple;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

public class UserRepository implements Repository<User> {
    private static final Logger LOGGER = LoggerFactory.getLogger(UsersHandler.class.getName());

    private static Function<Row, User> MAPPER = (row) ->
            User.of(
                    row.getString("username"),
                    row.getString("lastname"),
                    row.getString("firstname"),
                    row.getInteger("age"),
                    row.getString("nationality")
            );

    private final PgPool client;

    private UserRepository(PgPool client) {
        this.client = client;
    }

    public static UserRepository create(PgPool client) {
        return new UserRepository(client);
    }

    public Future<List<User>> findAll() {
        Promise<List<User>> promise = Promise.promise();
        client.query("SELECT * FROM users ORDER BY username ASC").execute(rs -> {
            if (rs.succeeded()) {
                List<User> list = new ArrayList<>();
                RowSet<Row> rows = rs.result();
                for (Row row: rows) {
                    User user = User.of(row.getString(0), row.getString(1), row.getString(2), row.getInteger(3), row.getString(4));
                    list.add(user);
                }
                promise.complete(list);
            } else {
                promise.fail(rs.cause().getMessage());
            }
        });
        return promise.future();
    }

    public Future<User> findByUsername(String username) {
        Objects.requireNonNull(username, "username can not be null");
        Promise<User> promise = Promise.promise();
        client.preparedQuery("SELECT * FROM users WHERE username=$1").execute(Tuple.of(username), rs -> {
            if (rs.succeeded()) {
                User user = null;
                RowSet<Row> rows = rs.result();
                if (rows.size() == 0) {
                    promise.fail("Username not found!");
                } else {
                    for (Row row : rows) {
                        user = User.of(row.getString(0), row.getString(1), row.getString(2), row.getInteger(3), row.getString(4));
                    }
                    promise.complete(user);
                }
            } else {
                promise.fail(rs.cause().getMessage());
            }
        });
        return promise.future();
    }

    public Future<User> save(User user) {
        Promise<User> promise = Promise.promise();
        client.preparedQuery("INSERT INTO users(username, lastname, firstname, age, nationality) VALUES($1, $2, $3, $4, $5)")
                .execute(Tuple.of(user.getUsername(), user.getLastname(), user.getFirstname(), user.getAge(), user.getNationality()), ar -> {
                    if (ar.succeeded()) {
                        promise.complete(user);
                    } else {
                        promise.fail(ar.cause().getMessage());
                    }
                });
        return promise.future();
    }

    public Future<String> deleteByUsername(String username) {
        Promise<String> promise = Promise.promise();
        client.preparedQuery("DELETE FROM users WHERE username=$1")
                .execute(Tuple.of(username), ar ->{
                    if (ar.succeeded()) {
                        promise.complete("User deleted successfully");
                    } else {
                        promise.fail(ar.cause().getMessage());
                    }
                });
        return promise.future();
    }

    public Future<User> update(User user) {
        Promise<User> promise = Promise.promise();
        client.preparedQuery("UPDATE users SET lastname=$1, firstname=$2, age=$3, nationality=$4 WHERE username=$5")
                .execute(Tuple.of(user.getLastname(), user.getFirstname(), user.getAge(), user.getNationality(), user.getUsername()), ar -> {
                    if (ar.succeeded()) {
                        promise.complete(user);
                    } else {
                        promise.fail(ar.cause().getMessage());
                    }
                });
        return promise.future();
    }
}
