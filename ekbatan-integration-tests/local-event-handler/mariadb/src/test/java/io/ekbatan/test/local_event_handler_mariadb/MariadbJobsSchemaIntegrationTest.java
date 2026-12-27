package io.ekbatan.test.local_event_handler_mariadb;

import static io.ekbatan.core.config.DataSourceConfig.Builder.dataSourceConfig;
import static io.ekbatan.core.persistence.ConnectionProvider.hikariConnectionProvider;
import static io.ekbatan.core.shard.DatabaseRegistry.Builder.databaseRegistry;

import io.ekbatan.core.persistence.ConnectionProvider;
import io.ekbatan.core.persistence.TransactionManager;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.test.local_event_handler.BaseJobsSchemaIntegrationTest;
import io.ekbatan.test.local_event_handler_mariadb.widget.repository.WidgetRepository;
import io.ekbatan.testsupport.testcontainers.ClasspathTransferable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import org.jooq.SQLDialect;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mariadb.MariaDBContainer;

/**
 * MariaDB: two services sharing one database, {@code shared_app}. Left out, both use
 * {@code shared_app.scheduled_tasks}, the table in the connection's database; set, each uses
 * {@code scheduled_tasks} in a database of its own. A third database, {@code payments_app}, has no
 * jobs table; the table exists only in {@code payments_jobs}.
 */
@Testcontainers
class MariadbJobsSchemaIntegrationTest extends BaseJobsSchemaIntegrationTest {

    @Container
    private static final MariaDBContainer DB = new MariaDBContainer("mariadb:11.8")
            .withDatabaseName("shared_app")
            .withUsername("test")
            .withPassword("test")
            .withCopyToContainer(
                    ClasspathTransferable.of("mariadb_init.sql"), "/docker-entrypoint-initdb.d/mariadb_init.sql")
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
            run(conn, "CREATE DATABASE " + ORDERS_JOBS + "; CREATE DATABASE " + BILLING_JOBS);
            createJobsTable(conn, ORDERS_JOBS);
            createJobsTable(conn, BILLING_JOBS);
            run(conn, "CREATE DATABASE payments_app; CREATE DATABASE " + PAYMENTS_JOBS);
            createJobsTable(conn, PAYMENTS_JOBS);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to create the tables", e);
        }
        SHARED_JOBS_POOL = pool(DB.getJdbcUrl());
        PAYMENTS_JOBS_POOL = pool(DB.getJdbcUrl().replace("/shared_app", "/payments_app"));
        ORDERS = registry(ORDERS_EVENTLOG);
        BILLING = registry(BILLING_EVENTLOG);
    }

    private static DatabaseRegistry registry(String eventlogSchema) {
        var appPool = pool(DB.getJdbcUrl());
        return databaseRegistry()
                .withDatabase(new TransactionManager(appPool, appPool, SQLDialect.MARIADB))
                .withEventlogSchema(eventlogSchema)
                .build();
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

    MariadbJobsSchemaIntegrationTest() {
        super(
                "mariadb",
                ORDERS,
                BILLING,
                new WidgetRepository(ORDERS),
                new WidgetRepository(BILLING),
                SHARED_JOBS_POOL,
                PAYMENTS_JOBS_POOL,
                "shared_app.scheduled_tasks",
                List.of("shared_app.widgets"));
    }

    @Override
    protected Connection connect() throws SQLException {
        return connectTo(DB.getJdbcUrl());
    }
}
