package com.kafka.consumer.repository;

import io.vertx.core.Future;

import java.util.List;

public interface Repository<T> {

    Future<List<T>> findAll();
    Future<T> findByUsername(String username);
    Future<T> save(T t);
    Future<String> deleteByUsername(String username);
    Future<T> update(T t);

}
