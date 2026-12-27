package io.ekbatan.test.local_event_handler_pg;

import static io.ekbatan.core.config.DataSourceConfig.Builder.dataSourceConfig;
import static io.ekbatan.core.persistence.ConnectionProvider.hikariConnectionProvider;
import static io.ekbatan.core.shard.DatabaseRegistry.Builder.databaseRegistry;

import io.ekbatan.core.persistence.TransactionManager;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.test.local_event_handler.BaseEventlogSchemaIntegrationTest;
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
 * PostgreSQL: both apps in one database, each with its event tables in a schema of its own, beside
 * the app's own {@code eventlog} schema.
 */
@Testcontainers
class PgEventlogSchemaIntegrationTest extends BaseEventlogSchemaIntegrationTest {

    @Container
    private static final PostgreSQLContainer DB = new PostgreSQLContainer("postgres:latest")
            .withDatabaseName("orders_app")
            .withUsername("test")
            .withPassword("test")
            .withEnv("TZ", "UTC");

    private static final DatabaseRegistry ORDERS;
    private static final DatabaseRegistry BILLING;

    static {
        DB.start();
        try (var conn = DriverManager.getConnection(DB.getJdbcUrl(), DB.getUsername(), DB.getPassword())) {
            createEventTables(conn, ORDERS_EVENTLOG);
            createEventTables(conn, BILLING_EVENTLOG);
            createTheAppsOwnEventlogTable(conn);
            createWidgetsTable(conn);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to create the tables", e);
        }
        ORDERS = registry(ORDERS_EVENTLOG);
        BILLING = registry(BILLING_EVENTLOG);
    }

    private static DatabaseRegistry registry(String eventlogSchema) {
        var provider = hikariConnectionProvider(dataSourceConfig()
                .jdbcUrl(DB.getJdbcUrl())
                .username(DB.getUsername())
                .password(DB.getPassword())
                .maximumPoolSize(4)
                .build());
        return databaseRegistry()
                .withDatabase(new TransactionManager(provider, provider, SQLDialect.POSTGRES))
                .withEventlogSchema(eventlogSchema)
                .build();
    }

    PgEventlogSchemaIntegrationTest() {
        super("pg", ORDERS, BILLING, new WidgetRepository(ORDERS), new WidgetRepository(BILLING), List.of("widgets"));
    }

    @Override
    protected Connection connect() throws SQLException {
        return DriverManager.getConnection(DB.getJdbcUrl(), DB.getUsername(), DB.getPassword());
    }
}
