package io.ekbatan.test.local_event_handler;

import static io.ekbatan.core.action.ActionExecutor.Builder.actionExecutor;
import static io.ekbatan.core.action.ActionRegistry.Builder.actionRegistry;
import static io.ekbatan.core.repository.RepositoryRegistry.Builder.repositoryRegistry;
import static io.ekbatan.events.localeventhandler.EventHandlerRegistry.eventHandlerRegistry;
import static io.ekbatan.events.localeventhandler.job.EventFanoutJob.eventFanoutJob;
import static io.ekbatan.events.localeventhandler.job.EventHandlingJob.eventHandlingJob;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.ekbatan.core.action.ActionExecutor;
import io.ekbatan.core.action.persister.event.EventPersister;
import io.ekbatan.core.action.persister.event.single_table_json.SingleTableJsonEventPersister;
import io.ekbatan.core.repository.AbstractRepository;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.core.shard.ShardIdentifier;
import io.ekbatan.events.localeventhandler.repository.EventNotificationRepository;
import io.ekbatan.test.local_event_handler.widget.action.WidgetCreateAction;
import io.ekbatan.test.local_event_handler.widget.handler.WidgetCreatedEmailHandler;
import io.ekbatan.test.local_event_handler.widget.models.Widget;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

/**
 * The event tables under a schema of the app's choosing ({@code ekbatan.sharding.eventlog-schema}),
 * on a database that also holds an {@code eventlog} schema of the app's own: an {@code events}
 * table of another shape, which nothing here may touch. A second app on the same server keeps
 * its event tables under a name of its own; the two never see each other's events.
 *
 * <p>The tables are created from this module's own migrations with the name replaced - the way an
 * app writes another name in its own migrations.
 *
 * <p>Each check also prints a {@code PROBE} line, compared with the Python and Rust ports.
 */
public abstract class BaseEventlogSchemaIntegrationTest {

    protected static final String ORDERS_EVENTLOG = "orders_eventlog";
    protected static final String BILLING_EVENTLOG = "billing_eventlog";

    private static final String APPS_OWN_ROW = "the app's own row";

    private final String probeName;
    private final DatabaseRegistry orders;
    private final DatabaseRegistry billing;
    private final AbstractRepository<Widget, ?, ?, UUID> ordersWidgets;
    private final AbstractRepository<Widget, ?, ?, UUID> billingWidgets;
    private final List<String> appTables;
    private final ObjectMapper objectMapper = new ObjectMapper();

    /**
     * @param probeName "pg", "mysql" or "mariadb".
     * @param orders the first app: its event tables under {@link #ORDERS_EVENTLOG}.
     * @param billing the second app, on the same server: its event tables under {@link #BILLING_EVENTLOG}.
     * @param ordersWidgets the first app's widget repository.
     * @param billingWidgets the second app's widget repository.
     * @param appTables the apps' own tables, emptied before each test.
     */
    protected BaseEventlogSchemaIntegrationTest(
            String probeName,
            DatabaseRegistry orders,
            DatabaseRegistry billing,
            AbstractRepository<Widget, ?, ?, UUID> ordersWidgets,
            AbstractRepository<Widget, ?, ?, UUID> billingWidgets,
            List<String> appTables) {
        this.probeName = probeName;
        this.orders = orders;
        this.billing = billing;
        this.ordersWidgets = ordersWidgets;
        this.billingWidgets = billingWidgets;
        this.appTables = List.copyOf(appTables);
    }

    /** {@return a new connection, outside Ekbatan, that can read every schema the test uses} */
    protected abstract Connection connect() throws SQLException;

    @BeforeEach
    void emptyTheTables() throws Exception {
        try (var conn = connect();
                var stmt = conn.createStatement()) {
            for (var schema : List.of(ORDERS_EVENTLOG, BILLING_EVENTLOG)) {
                stmt.execute("DELETE FROM " + schema + ".event_notifications");
                stmt.execute("DELETE FROM " + schema + ".events");
            }
            for (var table : appTables) {
                stmt.execute("DELETE FROM " + table);
            }
        }
    }

    @Test
    void the_event_is_written_fanned_out_and_handled_under_the_configured_name() throws Exception {
        // GIVEN
        assertThat(orders.eventlogSchema).isEqualTo(ORDERS_EVENTLOG);
        var handler = new WidgetCreatedEmailHandler();
        var registry = eventHandlerRegistry().withHandler(handler).build();

        // WHEN
        executor(orders, ordersWidgets, null)
                .execute(
                        () -> "tester",
                        WidgetCreateAction.class,
                        new WidgetCreateAction.Params(ShardIdentifier.DEFAULT, "alpha", "red"));

        // THEN - the event row is under the configured name
        var eventsInCustom = count("SELECT COUNT(*) FROM orders_eventlog.events WHERE delivered = FALSE");
        probe("events_in_custom", eventsInCustom);
        assertThat(eventsInCustom).isEqualTo(1);

        // WHEN
        eventFanoutJob()
                .databaseRegistry(orders)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build()
                .drainOneRound();
        eventHandlingJob()
                .databaseRegistry(orders)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .clock(Clock.systemUTC())
                .build()
                .drainOneRound();

        // THEN - fanned out and handled there too
        var notificationsInCustom = count("SELECT COUNT(*) FROM orders_eventlog.event_notifications");
        var state = text("SELECT state FROM orders_eventlog.event_notifications");
        probe("notifications_in_custom", notificationsInCustom);
        probe("notification_state", state);
        assertThat(notificationsInCustom).isEqualTo(1);
        assertThat(state).isEqualTo("SUCCEEDED");
        assertThat(count("SELECT COUNT(*) FROM orders_eventlog.events WHERE delivered = TRUE"))
                .isEqualTo(1);
        assertThat(handler.callCount()).isEqualTo(1);
        assertThat(handler.received().getFirst().name).isEqualTo("alpha");

        // AND - the app's own eventlog.events, of another shape, is as it was
        var untouched = count("SELECT COUNT(*) FROM eventlog.events") == 1
                && APPS_OWN_ROW.equals(text("SELECT note FROM eventlog.events WHERE id = 1"));
        probe("events_in_eventlog_app_table_untouched", untouched ? "yes" : "no");
        assertThat(untouched).isTrue();
    }

    @Test
    void a_rolled_back_action_leaves_no_event_under_the_configured_name() throws Exception {
        // GIVEN - the real persister, then a failure later in the same transaction
        var written = new SingleTableJsonEventPersister(orders, objectMapper);
        var seenInsideTheTransaction = new AtomicLong(-1);
        var seenFromAnotherConnection = new AtomicLong(-1);
        EventPersister failingAfterTheWrite =
                (namespace, actionName, started, completed, params, events, shard, actionEventId) -> {
                    written.persistActionEvents(
                            namespace, actionName, started, completed, params, events, shard, actionEventId);
                    seenInsideTheTransaction.set(orders.transactionManager(shard)
                            .currentTransactionDbContext()
                            .orElseThrow()
                            .fetchCount(DSL.table(DSL.name(ORDERS_EVENTLOG, "events"))));
                    seenFromAnotherConnection.set(uncheckedCount("SELECT COUNT(*) FROM orders_eventlog.events"));
                    throw new IllegalStateException("rolled back on purpose");
                };

        // WHEN
        assertThatThrownBy(() -> executor(orders, ordersWidgets, failingAfterTheWrite)
                        .execute(
                                () -> "tester",
                                WidgetCreateAction.class,
                                new WidgetCreateAction.Params(ShardIdentifier.DEFAULT, "rolled-back", "red")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("rolled back on purpose");

        // THEN - the event was written on the action's own connection, and went with its rollback
        var rolledBackActionEvents = count("SELECT COUNT(*) FROM orders_eventlog.events");
        probe("rolled_back_action_events", rolledBackActionEvents);
        assertThat(seenInsideTheTransaction.get()).isEqualTo(1);
        assertThat(seenFromAnotherConnection.get()).isZero();
        assertThat(rolledBackActionEvents).isZero();
        assertThat(ordersWidgets.findAll()).isEmpty();
    }

    @Test
    void two_apps_with_their_own_names_do_not_see_each_others_events() throws Exception {
        // GIVEN - the orders app writes one event
        var ordersHandler = new WidgetCreatedEmailHandler();
        var billingHandler = new WidgetCreatedEmailHandler();
        executor(orders, ordersWidgets, null)
                .execute(
                        () -> "tester",
                        WidgetCreateAction.class,
                        new WidgetCreateAction.Params(ShardIdentifier.DEFAULT, "orders-widget", "red"));

        // WHEN - the billing app runs its jobs first
        drain(billing, billingHandler);

        // THEN - it found nothing, and left the orders event waiting
        assertThat(count("SELECT COUNT(*) FROM billing_eventlog.event_notifications"))
                .isZero();
        assertThat(count("SELECT COUNT(*) FROM orders_eventlog.events WHERE delivered = FALSE"))
                .isEqualTo(1);
        assertThat(billingHandler.callCount()).isZero();

        // WHEN - each app writes and runs its own
        executor(billing, billingWidgets, null)
                .execute(
                        () -> "tester",
                        WidgetCreateAction.class,
                        new WidgetCreateAction.Params(ShardIdentifier.DEFAULT, "billing-widget", "blue"));
        drain(orders, ordersHandler);
        drain(billing, billingHandler);

        // THEN - each handled its own event only
        assertThat(ordersHandler.received()).extracting(e -> e.name).containsExactly("orders-widget");
        assertThat(billingHandler.received()).extracting(e -> e.name).containsExactly("billing-widget");
        assertThat(count("SELECT COUNT(*) FROM orders_eventlog.event_notifications WHERE state = 'SUCCEEDED'"))
                .isEqualTo(1);
        assertThat(count("SELECT COUNT(*) FROM billing_eventlog.event_notifications WHERE state = 'SUCCEEDED'"))
                .isEqualTo(1);
    }

    @Test
    void the_failure_and_expiry_updates_reach_the_configured_name() throws Exception {
        // GIVEN - one notification, through the fan-out
        var handler = new WidgetCreatedEmailHandler();
        executor(orders, ordersWidgets, null)
                .execute(
                        () -> "tester",
                        WidgetCreateAction.class,
                        new WidgetCreateAction.Params(ShardIdentifier.DEFAULT, "alpha", "red"));
        eventFanoutJob()
                .databaseRegistry(orders)
                .eventHandlerRegistry(
                        eventHandlerRegistry().withHandler(handler).build())
                .clock(Clock.systemUTC())
                .build()
                .drainOneRound();
        var repository = new EventNotificationRepository(orders);
        var id = UUID.fromString(text("SELECT id FROM orders_eventlog.event_notifications"));
        var now = Instant.now();

        // WHEN / THEN - the three updates the handling job makes when a call fails or runs out of time
        repository.markFailedBucket(List.of(id), now.plusSeconds(30), now, ShardIdentifier.DEFAULT);
        assertThat(text("SELECT state FROM orders_eventlog.event_notifications"))
                .isEqualTo("FAILED");
        assertThat(count("SELECT attempts FROM orders_eventlog.event_notifications"))
                .isEqualTo(1);

        repository.markExpiredAllPostFailure(List.of(id), now, ShardIdentifier.DEFAULT);
        assertThat(text("SELECT state FROM orders_eventlog.event_notifications"))
                .isEqualTo("EXPIRED");
        assertThat(count("SELECT attempts FROM orders_eventlog.event_notifications"))
                .isEqualTo(2);

        repository.markExpiredAllPreflight(List.of(id), now, ShardIdentifier.DEFAULT);
        assertThat(count("SELECT attempts FROM orders_eventlog.event_notifications"))
                .isEqualTo(2);
        assertThat(repository.findDue(ShardIdentifier.DEFAULT, 10, now.plusSeconds(3600)))
                .isEmpty();
        assertThat(handler.callCount()).isZero();
    }

    private ActionExecutor executor(
            DatabaseRegistry registry, AbstractRepository<Widget, ?, ?, UUID> widgets, EventPersister eventPersister) {
        var clock = Clock.systemUTC();
        return actionExecutor()
                .namespace("test.eventlog_schema")
                .databaseRegistry(registry)
                .objectMapper(objectMapper)
                .clock(clock)
                .eventPersister(eventPersister)
                .repositoryRegistry(repositoryRegistry()
                        .withModelRepository(Widget.class, widgets)
                        .build())
                .actionRegistry(actionRegistry()
                        .withAction(WidgetCreateAction.class, new WidgetCreateAction(clock))
                        .build())
                .build();
    }

    private void drain(DatabaseRegistry registry, WidgetCreatedEmailHandler handler) throws InterruptedException {
        var handlers = eventHandlerRegistry().withHandler(handler).build();
        eventFanoutJob()
                .databaseRegistry(registry)
                .eventHandlerRegistry(handlers)
                .clock(Clock.systemUTC())
                .build()
                .drainOneRound();
        eventHandlingJob()
                .databaseRegistry(registry)
                .eventHandlerRegistry(handlers)
                .objectMapper(objectMapper)
                .clock(Clock.systemUTC())
                .build()
                .drainOneRound();
    }

    private void probe(String key, Object value) {
        System.out.println("PROBE " + probeName + "." + key + ": " + value);
    }

    private long count(String sql) throws SQLException {
        return Long.parseLong(text(sql));
    }

    private long uncheckedCount(String sql) {
        try {
            return count(sql);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The one value of a one-row query, as text. */
    private String text(String sql) throws SQLException {
        try (var conn = connect();
                var stmt = conn.createStatement();
                var rs = stmt.executeQuery(sql)) {
            assertThat(rs.next()).as(sql).isTrue();
            var value = rs.getString(1);
            assertThat(rs.next()).as(sql).isFalse();
            return value;
        }
    }

    // -- setup helpers for the subclasses ------------------------------------------------------

    /**
     * Creates {@code events} and {@code event_notifications} under {@code schema}, from this
     * module's own migrations with {@code eventlog} replaced.
     */
    protected static void createEventTables(Connection conn, String schema) throws Exception {
        for (var file : List.of(
                "V0000__create_eventlog_schema.sql",
                "V0001__create__events.sql",
                "V0002__create__event_notifications.sql")) {
            var script = migration(file);
            if (script != null) {
                run(conn, script.replaceAll("\\beventlog\\b", schema));
            }
        }
    }

    /** Creates the app's own {@code eventlog.events}, of another shape, with one row. */
    protected static void createTheAppsOwnEventlogTable(Connection conn) throws Exception {
        run(conn, """
                CREATE SCHEMA eventlog;
                CREATE TABLE eventlog.events (id INT PRIMARY KEY, note VARCHAR(100) NOT NULL);
                INSERT INTO eventlog.events (id, note) VALUES (1, 'the app''s own row');
                """);
    }

    /** Creates the app's {@code widgets} table on {@code conn}'s database, from this module's migration. */
    protected static void createWidgetsTable(Connection conn) throws Exception {
        run(conn, migration("V0003__create__widgets.sql"));
    }

    private static String migration(String file) throws IOException {
        try (InputStream in = BaseEventlogSchemaIntegrationTest.class.getResourceAsStream("/db/migration/" + file)) {
            return in == null ? null : new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static void run(Connection conn, String script) throws SQLException {
        var withoutComments =
                script.lines().filter(line -> !line.strip().startsWith("--")).collect(Collectors.joining("\n"));
        try (var stmt = conn.createStatement()) {
            for (var statement : withoutComments.split(";")) {
                if (!statement.isBlank()) {
                    stmt.execute(statement);
                }
            }
        }
    }
}
