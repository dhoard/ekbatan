package io.ekbatan.test.local_event_handler_pg;

import static io.ekbatan.core.config.DataSourceConfig.Builder.dataSourceConfig;
import static io.ekbatan.core.persistence.ConnectionProvider.hikariConnectionProvider;
import static io.ekbatan.core.shard.DatabaseRegistry.Builder.databaseRegistry;

import io.ekbatan.core.persistence.ConnectionProvider;
import io.ekbatan.core.persistence.TransactionManager;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.test.local_event_handler.BaseJobsSchemaIntegrationTest;
import io.ekbatan.test.local_event_handler_pg.widget.repository.WidgetRepository;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import org.jooq.SQLDialect;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * PostgreSQL: two services in one database. Left out, both use {@code public.scheduled_tasks},
 * the connection's default schema; set, each uses {@code scheduled_tasks} in a schema of its own.
 * A third database, {@code payments_app}, has the table only under {@code payments_jobs}.
 */
@Testcontainers
class PgJobsSchemaIntegrationTest extends BaseJobsSchemaIntegrationTest {

    @Container
    private static final PostgreSQLContainer DB = new PostgreSQLContainer("postgres:latest")
            .withDatabaseName("shared_app")
            .withUsername("test")
            .withPassword("test")
            .withEnv("TZ", "UTC");

    private static final DatabaseRegistry ORDERS;
    private static final DatabaseRegistry BILLING;
    private static final ConnectionProvider SHARED_JOBS_POOL;
    private static final ConnectionProvider PAYMENTS_JOBS_POOL;

    static {
        DB.start();
        try (var conn = connectTo(DB.getJdbcUrl())) {
            createEventTables(conn, ORDERS_EVENTLOG);
            createEventTables(conn, BILLING_EVENTLOG);
            createWidgetsTable(conn);
            createJobsTable(conn, null);
            run(conn, "CREATE SCHEMA " + ORDERS_JOBS + "; CREATE SCHEMA " + BILLING_JOBS);
            createJobsTable(conn, ORDERS_JOBS);
            createJobsTable(conn, BILLING_JOBS);
            run(conn, "CREATE DATABASE payments_app");
        } catch (Exception e) {
            throw new IllegalStateException("Failed to create the tables", e);
        }
        try (var conn = connectTo(paymentsUrl())) {
            run(conn, "CREATE SCHEMA " + PAYMENTS_JOBS);
            createJobsTable(conn, PAYMENTS_JOBS);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to create the payments tables", e);
        }
        SHARED_JOBS_POOL = pool(DB.getJdbcUrl());
        PAYMENTS_JOBS_POOL = pool(paymentsUrl());
        ORDERS = registry(ORDERS_EVENTLOG);
        BILLING = registry(BILLING_EVENTLOG);
    }

    private static DatabaseRegistry registry(String eventlogSchema) {
        var appPool = pool(DB.getJdbcUrl());
        return databaseRegistry()
                .withDatabase(new TransactionManager(appPool, appPool, SQLDialect.POSTGRES))
                .withEventlogSchema(eventlogSchema)
                .build();
    }

    private static String paymentsUrl() {
        return DB.getJdbcUrl().replace("/shared_app", "/payments_app");
    }

    private static Connection connectTo(String url) throws SQLException {
        return DriverManager.getConnection(url, DB.getUsername(), DB.getPassword());
    }

    private static ConnectionProvider pool(String url) {
        return hikariConnectionProvider(dataSourceConfig()
                .jdbcUrl(url)
                .username(DB.getUsername())
                .password(DB.getPassword())
                .maximumPoolSize(4)
                .build());
    }

    PgJobsSchemaIntegrationTest() {
        super(
                "pg",
                ORDERS,
                BILLING,
                new WidgetRepository(ORDERS),
                new WidgetRepository(BILLING),
                SHARED_JOBS_POOL,
                PAYMENTS_JOBS_POOL,
                "public.scheduled_tasks",
                List.of("widgets"));
    }

    @Override
    protected Connection connect() throws SQLException {
        return connectTo(DB.getJdbcUrl());
    }
}
