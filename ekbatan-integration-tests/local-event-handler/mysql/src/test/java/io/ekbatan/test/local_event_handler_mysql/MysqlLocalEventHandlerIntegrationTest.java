package io.ekbatan.test.local_event_handler_mysql;

import static io.ekbatan.core.action.ActionExecutor.Builder.actionExecutor;
import static io.ekbatan.core.action.ActionRegistry.Builder.actionRegistry;
import static io.ekbatan.core.config.DataSourceConfig.Builder.dataSourceConfig;
import static io.ekbatan.core.persistence.ConnectionProvider.hikariConnectionProvider;
import static io.ekbatan.core.repository.RepositoryRegistry.Builder.repositoryRegistry;
import static io.ekbatan.core.shard.DatabaseRegistry.Builder.databaseRegistry;
import static io.ekbatan.events.localeventhandler.EventHandlerRegistry.eventHandlerRegistry;
import static io.ekbatan.events.localeventhandler.job.EventFanoutJob.eventFanoutJob;
import static io.ekbatan.events.localeventhandler.job.EventHandlingJob.eventHandlingJob;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.ekbatan.core.action.Action;
import io.ekbatan.core.domain.ModelEvent;
import io.ekbatan.core.persistence.ConnectionProvider;
import io.ekbatan.core.persistence.TransactionManager;
import io.ekbatan.core.repository.AbstractRepository;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.core.shard.ShardIdentifier;
import io.ekbatan.events.localeventhandler.EventEnvelope;
import io.ekbatan.events.localeventhandler.EventHandler;
import io.ekbatan.flyway.FlywayMigrator;
import io.ekbatan.test.local_event_handler.BaseLocalEventHandlerIntegrationTest;
import io.ekbatan.test.local_event_handler.widget.action.WidgetCreateAction;
import io.ekbatan.test.local_event_handler.widget.models.Widget;
import io.ekbatan.test.local_event_handler_mysql.audit.repository.AuditEntryRepository;
import io.ekbatan.test.local_event_handler_mysql.note.repository.NoteRepository;
import io.ekbatan.test.local_event_handler_mysql.widget.repository.WidgetRepository;
import io.ekbatan.testsupport.testcontainers.ClasspathTransferable;
import java.math.BigDecimal;
import java.security.Principal;
import java.sql.SQLException;
import java.time.Clock;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.jooq.SQLDialect;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

@Testcontainers
class MysqlLocalEventHandlerIntegrationTest extends BaseLocalEventHandlerIntegrationTest {

    @Container
    private static final MySQLContainer DB = new MySQLContainer("mysql:9.4.0")
            .withDatabaseName("testdb")
            .withUsername("test")
            .withPassword("test")
            .withCopyToContainer(
                    ClasspathTransferable.of("mysql_init.sql"), "/docker-entrypoint-initdb.d/mysql_init.sql")
            .withEnv("TZ", "UTC");

    private static final ConnectionProvider CONNECTION_PROVIDER;
    private static final DatabaseRegistry DB_REGISTRY;

    static {
        DB.start();

        var config = dataSourceConfig()
                .jdbcUrl(DB.getJdbcUrl())
                .username(DB.getUsername())
                .password(DB.getPassword())
                .maximumPoolSize(8)
                .build();
        CONNECTION_PROVIDER = hikariConnectionProvider(config);

        FlywayMigrator.migrate(DB.getJdbcUrl(), DB.getUsername(), DB.getPassword());

        var tm = new TransactionManager(CONNECTION_PROVIDER, CONNECTION_PROVIDER, SQLDialect.MYSQL);
        DB_REGISTRY = databaseRegistry().withDatabase(tm).build();
    }

    MysqlLocalEventHandlerIntegrationTest() {
        super(
                DB_REGISTRY,
                List.of(ShardIdentifier.DEFAULT),
                new WidgetRepository(DB_REGISTRY),
                new NoteRepository(DB_REGISTRY),
                new AuditEntryRepository(DB_REGISTRY));
    }

    @Override
    protected void truncateAllTables() throws Exception {
        try (var conn = CONNECTION_PROVIDER.acquire();
                var stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE eventlog.event_notifications");
            stmt.execute("TRUNCATE TABLE eventlog.events");
            stmt.execute("TRUNCATE TABLE widgets");
            stmt.execute("TRUNCATE TABLE notes");
            stmt.execute("TRUNCATE TABLE audit_entries");
        }
    }

    @Override
    protected long countNotificationsOnShard(String state, ShardIdentifier shard) throws Exception {
        try (var conn = CONNECTION_PROVIDER.acquire();
                var stmt = conn.createStatement();
                var rs = stmt.executeQuery(
                        "SELECT COUNT(*) FROM eventlog.event_notifications WHERE state = '" + state + "'")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    @Override
    protected long countEventsDeliveredOnShard(boolean delivered, ShardIdentifier shard) throws Exception {
        try (var conn = CONNECTION_PROVIDER.acquire();
                var stmt = conn.createStatement();
                var rs = stmt.executeQuery("SELECT COUNT(*) FROM eventlog.events WHERE delivered = " + delivered)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    /** The one value of a one-row query, as the database keeps it. */
    private static String queryOne(String sql) throws SQLException {
        try (var conn = CONNECTION_PROVIDER.acquire();
                var stmt = conn.createStatement();
                var rs = stmt.executeQuery(sql)) {
            assertThat(rs.next()).as(sql).isTrue();
            var value = rs.getString(1);
            assertThat(rs.next()).as(sql).isFalse();
            return value;
        }
    }

    @Test
    void a_deposit_keeps_its_decimals_from_the_action_to_the_handler() throws Exception {
        // GIVEN - payload and action_params are text columns on MySQL, not MySQL's JSON type, which
        // would keep 120.50 as the double 120.5
        var clock = Clock.systemUTC();
        var depositExecutor = actionExecutor()
                .namespace("test.local_event_handler")
                .databaseRegistry(databaseRegistry)
                .objectMapper(objectMapper)
                .clock(clock)
                .repositoryRegistry(repositoryRegistry()
                        .withModelRepository(Widget.class, widgetRepo)
                        .build())
                .actionRegistry(actionRegistry()
                        .withAction(WidgetCreateAction.class, new WidgetCreateAction(clock))
                        .withAction(WidgetDepositAction.class, new WidgetDepositAction(clock, widgetRepo))
                        .build())
                .build();
        var handler = new WidgetMoneyDepositedHandler();
        var registry = eventHandlerRegistry().withHandler(handler).build();
        var widget = depositExecutor.execute(
                () -> "tester",
                WidgetCreateAction.class,
                new WidgetCreateAction.Params(ShardIdentifier.DEFAULT, "alpha", "red"));
        var widgetId = widget.id.getValue();

        // WHEN
        depositExecutor.execute(
                () -> "tester",
                WidgetDepositAction.class,
                new WidgetDepositAction.Params(widgetId, new BigDecimal("19.99")));

        // THEN - the event row is byte for byte the JSON Java wrote
        var expectedPayload = objectMapper.writeValueAsString(objectMapper.valueToTree(
                new WidgetMoneyDepositedEvent(widgetId.toString(), new BigDecimal("19.99"), new BigDecimal("120.50"))));
        var payload = queryOne("SELECT payload FROM eventlog.events WHERE event_type = 'WidgetMoneyDepositedEvent'");
        var params =
                queryOne("SELECT action_params FROM eventlog.events WHERE event_type = 'WidgetMoneyDepositedEvent'");
        assertThat(payload).isEqualTo(expectedPayload).contains("\"newBalance\":120.50");
        assertThat(params).isEqualTo("{\"widgetId\":\"" + widgetId + "\",\"amount\":19.99}");

        // WHEN
        eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(clock)
                .build()
                .drainOneRound();

        // THEN - the notification is a copy of the event row, byte for byte
        assertThat(queryOne("SELECT payload FROM eventlog.event_notifications")).isEqualTo(payload);
        assertThat(queryOne("SELECT action_params FROM eventlog.event_notifications"))
                .isEqualTo(params);

        // WHEN
        eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .clock(clock)
                .build()
                .drainOneRound();

        // THEN - the handler is given the decimals as written, scale and all
        assertThat(handler.received()).singleElement().satisfies(envelope -> {
            assertThat(envelope.event.amount).isEqualTo(new BigDecimal("19.99"));
            assertThat(envelope.event.newBalance).isEqualTo(new BigDecimal("120.50"));
            assertThat(envelope.actionParams.get("amount").decimalValue()).isEqualTo(new BigDecimal("19.99"));
        });
    }

    @Test
    void a_notification_payload_that_is_not_json_is_refused() {
        // GIVEN - the text columns keep the check MySQL's JSON type made
        var db = databaseRegistry.primary.get(ShardIdentifier.DEFAULT);

        // WHEN / THEN
        assertThatThrownBy(() -> db.execute(
                        "insert into eventlog.event_notifications (id, event_id, handler_name, namespace,"
                                + " action_id, action_name, action_params, started_date, completion_date,"
                                + " event_type, payload, event_date, state, attempts, next_retry_at,"
                                + " created_date, updated_date) values (?, ?, 'h', 'n', ?, 'a', '{}', now(6),"
                                + " now(6), 'E', 'not json', now(6), 'PENDING', 0, now(6), now(6), now(6))",
                        UUID.randomUUID().toString(),
                        UUID.randomUUID().toString(),
                        UUID.randomUUID().toString()))
                .hasMessageContaining("Check constraint");
    }

    /** A deposit on a widget: an event that carries two decimals, as a wallet's would. */
    public static final class WidgetMoneyDepositedEvent extends ModelEvent<Widget> {
        public final BigDecimal amount;
        public final BigDecimal newBalance;

        WidgetMoneyDepositedEvent(String widgetId, BigDecimal amount, BigDecimal newBalance) {
            super(widgetId, Widget.class);
            this.amount = amount;
            this.newBalance = newBalance;
        }

        @JsonCreator
        WidgetMoneyDepositedEvent(
                @JsonProperty("modelId") String modelId,
                @JsonProperty("modelName") String modelName,
                @JsonProperty("amount") BigDecimal amount,
                @JsonProperty("newBalance") BigDecimal newBalance) {
            this(modelId, amount, newBalance);
        }
    }

    /** Deposits on a widget: the widget as it was, with the deposit event on it. */
    public static final class WidgetDepositAction extends Action<WidgetDepositAction.Params, Widget> {

        public record Params(UUID widgetId, BigDecimal amount) {}

        private final AbstractRepository<Widget, ?, ?, UUID> widgets;

        WidgetDepositAction(Clock clock, AbstractRepository<Widget, ?, ?, UUID> widgets) {
            super(clock);
            this.widgets = widgets;
        }

        @Override
        protected Widget perform(Principal principal, Params params) {
            final var widget = widgets.findById(params.widgetId()).orElseThrow();
            return plan().update(widget.copy()
                    .withEvent(new WidgetMoneyDepositedEvent(
                            params.widgetId().toString(), params.amount(), new BigDecimal("120.50")))
                    .build());
        }
    }

    /** Keeps every deposit it is given. */
    static final class WidgetMoneyDepositedHandler implements EventHandler<WidgetMoneyDepositedEvent> {

        private final List<EventEnvelope<WidgetMoneyDepositedEvent>> received = new CopyOnWriteArrayList<>();

        @Override
        public String name() {
            return "widget-money-deposited-handler";
        }

        @Override
        public Class<WidgetMoneyDepositedEvent> eventType() {
            return WidgetMoneyDepositedEvent.class;
        }

        @Override
        public void handle(EventEnvelope<WidgetMoneyDepositedEvent> envelope) {
            received.add(envelope);
        }

        List<EventEnvelope<WidgetMoneyDepositedEvent>> received() {
            return List.copyOf(received);
        }
    }
}
