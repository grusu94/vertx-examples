package com.kafka.consumer.helper;

import com.kafka.consumer.model.User;
import com.kafka.consumer.repository.Repository;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.RoutingContext;

import static com.kafka.consumer.helper.HttpServerHelper.showMessageToPage;


public class UsersHandler {
    private Repository<User> userRepository;
    private FileHelper fileHelper;

    private UsersHandler(Repository<User> userRepository) {
        this.userRepository = userRepository;
    }

    private UsersHandler(Repository<User> userRepository, FileHelper fileHelper) {
        this.userRepository = userRepository;
        this.fileHelper = fileHelper;
    }

    public static UsersHandler create(Repository<User> userRepository) {
        return new UsersHandler(userRepository);
    }

    public static UsersHandler create(Repository<User> userRepository, FileHelper fileHelper) {
        return new UsersHandler(userRepository, fileHelper);
    }

    public void allFromFile(RoutingContext routingContext) {
        this.fileHelper.getAllUsers(routingContext.vertx()).onComplete(rs -> {
            if (rs.succeeded()) {
                JsonArray jsonArray = rs.result();
                showMessageToPage(routingContext, 200, jsonArray.toString());
            } else {
                showMessageToPage(routingContext, 404, "Error in retrieving users from file: " + rs.cause().getMessage());
            }
        });
    }
    public void all(RoutingContext routingContext) {
        this.userRepository.findAll().onComplete(rs -> {
            if (rs.succeeded()) {
                JsonArray jsonArray = new JsonArray(rs.result());
                showMessageToPage(routingContext, 200, jsonArray.toString());
            } else {
                showMessageToPage(routingContext, 500, rs.cause().getMessage());
            }
        });
    }

    public void getFromFile(RoutingContext routingContext) {
        final String username = routingContext.request().getParam("username");
        this.fileHelper.getAllUsers(routingContext.vertx())
                .compose(usr -> this.fileHelper.getUser(usr, username))
                .onComplete(ar -> {
                    if (ar.succeeded()) {
                        showMessageToPage(routingContext, 200, ar.result());
                    } else {
                        showMessageToPage(routingContext, 404, "Error in retrieving user from file: " + ar.cause().getMessage());
                    }
                });
    }

    public void get(RoutingContext routingContext) {
        final String username = routingContext.request().getParam("username");
        this.userRepository.findByUsername(username).onComplete(rs -> {
            if (rs.succeeded()) {
                showMessageToPage(routingContext, 200, Json.encode(rs.result()));
            } else {
                if (rs.cause().getMessage().contains("Username not found!")) {
                    showMessageToPage(routingContext, 404, rs.cause().getMessage());
                } else {
                    showMessageToPage(routingContext, 500, rs.cause().getMessage());
                }
            }
        });
    }

    public void saveToFile(RoutingContext routingContext) {
        final User user = routingContext.getBodyAsJson().mapTo(User.class);
        JsonObject userJson = JsonObject.mapFrom(user);
        this.fileHelper.getAllUsers(routingContext.vertx())
                .onComplete(res -> {
                    if (res.succeeded()) {
                        JsonArray array = res.result();
                        JsonObject completeUser = new JsonObject().put(user.getUsername(), userJson);
                        array.add(completeUser);
                        this.fileHelper.truncateFile(routingContext.vertx()).onComplete(rs -> {
                            if (rs.succeeded()) {
                                this.fileHelper.writeToFile(routingContext.vertx(), array);
                            }
                        });
                        showMessageToPage(routingContext, 201, userJson.toString());
                    } else {
                        showMessageToPage(routingContext, 500, res.cause().getMessage());
                    }
                });
    }

    public void save(RoutingContext routingContext) {
        final User user = routingContext.getBodyAsJson().mapTo(User.class);
        this.userRepository.save(user).onComplete(rs -> {
            if (rs.succeeded()) {
                showMessageToPage(routingContext, 201, Json.encode(user));
            } else {
                showMessageToPage(routingContext, 500, rs.cause().getMessage());
            }
        });
    }

    public void deleteFromFile(RoutingContext routingContext) {
        final String username = routingContext.request().getParam("username");
        this.fileHelper.getAllUsers(routingContext.vertx())
            .onComplete(res -> {
                if (res.succeeded()) {
                    JsonArray jsonArray = res.result();
                    int count = 0;
                    for (int i = 0; i < jsonArray.size(); i++) {
                        if (jsonArray.getJsonObject(i).containsKey(username)){
                            jsonArray.remove(i);
                            count++;
                        }
                    }
                    this.fileHelper.truncateFile(routingContext.vertx()).onComplete(rs -> {
                        if (rs.succeeded()) {
                            this.fileHelper.writeToFile(routingContext.vertx(), jsonArray);
                        }
                    });

                    if (count > 0) {
                        showMessageToPage(routingContext, 200, "User deleted successfully!");
                    } else {
                        showMessageToPage(routingContext, 404, "User not found!");
                    }
                } else {
                    showMessageToPage(routingContext, 500, "There were some problems in opening file: " + Constants.FILE_OUTPUT_PATH);
                }
            });
    }

    public void delete(RoutingContext routingContext) {
        final String username = routingContext.request().getParam("username");
        this.userRepository.findByUsername(username)
                .compose(user -> this.userRepository.deleteByUsername(username))
                    .onSuccess(rs -> showMessageToPage(routingContext, 204, ""))
                    .onFailure(throwable -> showMessageToPage(routingContext, 500, throwable.getCause().getMessage()));
    }

    public void update(RoutingContext routingContext) {
        final String username = routingContext.request().getParam("username");
        final User user = routingContext.getBodyAsJson().mapTo(User.class);
        this.userRepository.findByUsername(username)
                .compose(usr -> {
                    usr.setLastname(user.getLastname());
                    usr.setFirstname(user.getFirstname());
                    usr.setAge(user.getAge());
                    usr.setNationality(user.getNationality());
                    return this.userRepository.update(usr);
                })
                .onSuccess(rs -> {
                    showMessageToPage(routingContext, 204, "User updated successfully!");
                })
                .onFailure(throwable -> showMessageToPage(routingContext, 500, throwable.getMessage()));
    }

    public void updateToFile(RoutingContext routingContext) {
        final String username = routingContext.request().getParam("username");
        final User user = routingContext.getBodyAsJson().mapTo(User.class);
        JsonObject userJson = JsonObject.mapFrom(user);
        this.fileHelper.getAllUsers(routingContext.vertx())
            .onComplete(res -> {
                if (res.succeeded()) {
                    JsonArray jsonArray = res.result();
                    int count = 0;
                    for (int i = 0; i < jsonArray.size(); i++) {
                        if (jsonArray.getJsonObject(i).containsKey(username)) {
                            jsonArray.remove(i);
                            count++;
                        }
                    }
                    jsonArray.add(new JsonObject().put(user.getUsername(), userJson));
                    this.fileHelper.truncateFile(routingContext.vertx()).onComplete(rs -> {
                        if (rs.succeeded()) {
                            this.fileHelper.writeToFile(routingContext.vertx(), jsonArray);
                        }
                    });

                    if (count > 0) {
                        showMessageToPage(routingContext, 200, "User updated successfully!");
                    } else {
                        showMessageToPage(routingContext, 404, "User not found!");
                    }
                } else {
                    showMessageToPage(routingContext, 500, "There were some problems in opening file: " + Constants.FILE_OUTPUT_PATH);
                }
            });
    }
}
