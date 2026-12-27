package io.ekbatan.core.action.persister.event.single_table_json;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.ekbatan.core.config.DataSourceConfig;
import io.ekbatan.core.persistence.ConnectionProvider;
import io.ekbatan.core.persistence.TransactionManager;
import io.ekbatan.core.shard.ShardIdentifier;
import io.ekbatan.core.test.event.TestModelEvent;
import io.ekbatan.flyway.FlywayMigrator;
import io.ekbatan.testsupport.testcontainers.ClasspathTransferable;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.jooq.SQLDialect;
import org.jooq.exception.DataAccessException;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

@Testcontainers
class MysqlSingleTableJsonEventPersisterTest extends BaseSingleTableJsonEventPersisterTest {

    @Container
    private static final MySQLContainer DB_CONTAINER = new MySQLContainer("mysql:9.4.0")
            .withDatabaseName("testdb")
            .withUsername("test")
            .withPassword("test")
            .withCopyToContainer(
                    ClasspathTransferable.of("mysql_init.sql"), "/docker-entrypoint-initdb.d/mysql_init.sql")
            .withEnv("TZ", "UTC");

    private static final TransactionManager TRANSACTION_MANAGER;

    static {
        DB_CONTAINER.start();

        var jdbcUrl = DB_CONTAINER.getJdbcUrl();
        var username = DB_CONTAINER.getUsername();
        var password = DB_CONTAINER.getPassword();

        var dataSourceConfig = DataSourceConfig.Builder.dataSourceConfig()
                .jdbcUrl(jdbcUrl)
                .username(username)
                .password(password)
                .maximumPoolSize(10)
                .build();
        var primaryConnectionProvider = ConnectionProvider.hikariConnectionProvider(dataSourceConfig);
        var secondaryConnectionProvider = ConnectionProvider.hikariConnectionProvider(dataSourceConfig);
        TRANSACTION_MANAGER =
                new TransactionManager(primaryConnectionProvider, secondaryConnectionProvider, SQLDialect.MYSQL);

        FlywayMigrator.migrate(jdbcUrl, username, password);
    }

    MysqlSingleTableJsonEventPersisterTest() {
        super(TRANSACTION_MANAGER);
    }

    @Test
    void should_store_the_json_exactly_as_written() {
        // GIVEN - payload and action_params are text columns on MySQL, not MySQL's JSON type, which
        // would keep 120.50 as the double 120.5, reorder the keys and add spaces
        var objectMapper = new tools.jackson.databind.ObjectMapper();
        var event = new TestModelEvent(
                UUID.randomUUID().toString(),
                "deposit",
                Instant.parse("2025-01-15T10:00:00Z"),
                1,
                new BigDecimal("120.50"),
                UUID.fromString("00000000-0000-0000-0000-000000000001"),
                true,
                List.of("vip"));
        var params = new DepositParams("w-1", new BigDecimal("19.99"));

        // WHEN
        var persisted = persistAndFetchEvents(
                        objectMapper,
                        "com.example.finance",
                        "DepositAction",
                        Instant.now(),
                        Instant.now(),
                        params,
                        List.of(event))
                .getFirst();

        // THEN - byte for byte the JSON Java wrote
        assertThat(storedJsonText("payload", persisted.id))
                .isEqualTo(objectMapper.writeValueAsString(objectMapper.valueToTree(event)))
                .contains("\"amount\":120.50");
        assertThat(storedJsonText("action_params", persisted.id)).isEqualTo("{\"walletId\":\"w-1\",\"amount\":19.99}");
    }

    @Test
    void should_refuse_a_payload_that_is_not_json() {
        // GIVEN - the text columns keep the check MySQL's JSON type made
        var db = databaseRegistry.primary.get(ShardIdentifier.DEFAULT);

        // WHEN / THEN
        assertThatThrownBy(() -> db.execute(
                        "insert into eventlog.events (id, namespace, action_id, action_name, action_params,"
                                + " started_date, completion_date, payload, event_date, delivered)"
                                + " values (?, 'n', ?, 'a', '{}', now(6), now(6), 'not json', now(6), false)",
                        UUID.randomUUID().toString(),
                        UUID.randomUUID().toString()))
                .isInstanceOf(DataAccessException.class)
                .hasMessageContaining("Check constraint");
    }
}
