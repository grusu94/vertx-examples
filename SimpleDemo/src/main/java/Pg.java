import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.pgclient.PgPool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;

public class Pg extends AbstractVerticle {
    @Override
    public void start(Promise<Void> startPromise) throws Exception {
        PgPool client = pgPool();

        client
            .query("SELECT * FROM company WHERE name='Paul'")
            .execute(ar -> {
                if (ar.succeeded()) {
                    RowSet<Row> result = ar.result();
                    System.out.println("Got " + result.size() + " rows ");
                } else {
                    System.out.println("Failure: " + ar.cause().getMessage());
                }

                // Now close the pool
                client.close();
            });
    }

    private PgPool pgPool() {
        PgConnectOptions connectOptions = new PgConnectOptions()
                .setPort(5432)
                .setHost("localhost")
                .setDatabase("postgres")
                .setUser("postgres")
                .setPassword("postgres");
        // Pool Options
        PoolOptions poolOptions = new PoolOptions().setMaxSize(5);
        // Create the pool from the data object
        PgPool pool = PgPool.pool(vertx, connectOptions, poolOptions);
        return pool;
    }
}
