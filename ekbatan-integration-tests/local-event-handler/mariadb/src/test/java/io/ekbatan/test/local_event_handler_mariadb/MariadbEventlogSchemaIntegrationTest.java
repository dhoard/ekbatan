package io.ekbatan.test.local_event_handler_mariadb;

import static io.ekbatan.core.config.DataSourceConfig.Builder.dataSourceConfig;
import static io.ekbatan.core.persistence.ConnectionProvider.hikariConnectionProvider;
import static io.ekbatan.core.shard.DatabaseRegistry.Builder.databaseRegistry;

import io.ekbatan.core.persistence.TransactionManager;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.test.local_event_handler.BaseEventlogSchemaIntegrationTest;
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
 * MariaDB: two apps on one server, each with its own database and its event tables in a database
 * of its own, beside an {@code eventlog} database the first app uses for its own tables.
 */
@Testcontainers
class MariadbEventlogSchemaIntegrationTest extends BaseEventlogSchemaIntegrationTest {

    @Container
    private static final MariaDBContainer DB = new MariaDBContainer("mariadb:11.8")
            .withDatabaseName("orders_app")
            .withUsername("test")
            .withPassword("test")
            .withCopyToContainer(
                    ClasspathTransferable.of("mariadb_init.sql"), "/docker-entrypoint-initdb.d/mariadb_init.sql")
            .withEnv("TZ", "UTC");

    private static final DatabaseRegistry ORDERS;
    private static final DatabaseRegistry BILLING;

    static {
        DB.start();
        try (var conn = DriverManager.getConnection(DB.getJdbcUrl(), DB.getUsername(), DB.getPassword());
                var stmt = conn.createStatement()) {
            createEventTables(conn, ORDERS_EVENTLOG);
            createEventTables(conn, BILLING_EVENTLOG);
            createTheAppsOwnEventlogTable(conn);
            createWidgetsTable(conn);
            stmt.execute("CREATE DATABASE billing_app");
        } catch (Exception e) {
            throw new IllegalStateException("Failed to create the tables", e);
        }
        try (var conn = DriverManager.getConnection(billingUrl(), DB.getUsername(), DB.getPassword())) {
            createWidgetsTable(conn);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to create the billing app's tables", e);
        }
        ORDERS = registry(DB.getJdbcUrl(), ORDERS_EVENTLOG);
        BILLING = registry(billingUrl(), BILLING_EVENTLOG);
    }

    private static String billingUrl() {
        return DB.getJdbcUrl().replace("/orders_app", "/billing_app");
    }

    private static DatabaseRegistry registry(String jdbcUrl, String eventlogSchema) {
        var provider = hikariConnectionProvider(dataSourceConfig()
                .jdbcUrl(jdbcUrl)
                .username(DB.getUsername())
                .password(DB.getPassword())
                .maximumPoolSize(4)
                .build());
        return databaseRegistry()
                .withDatabase(new TransactionManager(provider, provider, SQLDialect.MARIADB))
                .withEventlogSchema(eventlogSchema)
                .build();
    }

    MariadbEventlogSchemaIntegrationTest() {
        super(
                "mariadb",
                ORDERS,
                BILLING,
                new WidgetRepository(ORDERS),
                new WidgetRepository(BILLING),
                List.of("orders_app.widgets", "billing_app.widgets"));
    }

    @Override
    protected Connection connect() throws SQLException {
        return DriverManager.getConnection(DB.getJdbcUrl(), DB.getUsername(), DB.getPassword());
    }
}
