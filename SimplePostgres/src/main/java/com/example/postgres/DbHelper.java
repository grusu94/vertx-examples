package com.example.postgres;

import io.vertx.core.Vertx;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.pgclient.PgPool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;

public class DbHelper {

  Vertx vertx;

  public DbHelper(Vertx vertx) {
    this.vertx = vertx;
  }

  public PgConnectOptions getConnectionOptions() {
    System.out.println("---------------in getConnectionOptions");
    return new PgConnectOptions()
      .setPort(5432)
      .setHost("localhost")
      .setDatabase("test_database")
      .setUser("postgres")
      .setPassword("root");
  }

  public PoolOptions getPoolOptions() {
    System.out.println("---------------in getPoolOptions");
    return new PoolOptions()
      .setMaxSize(5);
  }

  public PgPool getPool() {
    System.out.println("---------------in getPool");
    return PgPool.pool(vertx, getConnectionOptions(), getPoolOptions());
  }

  public void getAllUsers() {
    System.out.println("---------------in getAllUsers");
    PgPool pool = PgPool.pool(vertx, getConnectionOptions(), getPoolOptions());
    System.out.println("-->" + pool);
    pool.query("SELECT * FROM users;")
      .execute(ar2 -> {
        if (ar2.succeeded()) {
          RowSet<Row> row = ar2.result();
          System.out.println(row);
        }
      });
  }
}
