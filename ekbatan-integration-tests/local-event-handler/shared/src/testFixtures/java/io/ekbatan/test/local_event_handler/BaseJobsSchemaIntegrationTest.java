package io.ekbatan.test.local_event_handler;

import static io.ekbatan.core.action.ActionExecutor.Builder.actionExecutor;
import static io.ekbatan.core.action.ActionRegistry.Builder.actionRegistry;
import static io.ekbatan.core.repository.RepositoryRegistry.Builder.repositoryRegistry;
import static io.ekbatan.distributedjobs.JobRegistry.jobRegistry;
import static io.ekbatan.events.localeventhandler.EventHandlerRegistry.eventHandlerRegistry;
import static io.ekbatan.events.localeventhandler.job.EventFanoutJob.eventFanoutJob;
import static io.ekbatan.events.localeventhandler.job.EventHandlingJob.eventHandlingJob;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.github.kagkarlsson.scheduler.task.ExecutionContext;
import com.github.kagkarlsson.scheduler.task.schedule.FixedDelay;
import com.github.kagkarlsson.scheduler.task.schedule.Schedule;
import io.ekbatan.core.persistence.ConnectionProvider;
import io.ekbatan.core.repository.AbstractRepository;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.core.shard.ShardIdentifier;
import io.ekbatan.distributedjobs.DistributedJob;
import io.ekbatan.distributedjobs.JobRegistry;
import io.ekbatan.test.local_event_handler.widget.action.WidgetCreateAction;
import io.ekbatan.test.local_event_handler.widget.handler.WidgetCreatedEmailHandler;
import io.ekbatan.test.local_event_handler.widget.models.Widget;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

/**
 * The jobs table, db-scheduler's {@code scheduled_tasks}, when two services share one database
 * ({@code ekbatan.jobs.schema}).
 *
 * <p>Left out, both services use the one {@code scheduled_tasks} in the database's default place:
 *
 * <ul>
 *   <li>Ekbatan's two event jobs have the same names in every service, so the two services share
 *       one row each. A service's event job holds its row for as long as the service runs, so the
 *       service that started second never runs its own: its events are never handled.</li>
 *   <li>Each service's scheduler meets the other's rows as tasks it doesn't know, and db-scheduler
 *       deletes those once it has seen them unknown for {@code deleteUnresolvedAfter} - 14 days by
 *       default, shortened here to one second. The other service's job then never runs again.</li>
 * </ul>
 *
 * <p>Set, each service's rows are in a schema of its own and neither happens.
 *
 * <p>Each check also prints a {@code PROBE} line, compared with the Python and Rust ports.
 */
public abstract class BaseJobsSchemaIntegrationTest {

    protected static final String ORDERS_EVENTLOG = "orders_eventlog";
    protected static final String BILLING_EVENTLOG = "billing_eventlog";
    protected static final String ORDERS_JOBS = "orders_jobs";
    protected static final String BILLING_JOBS = "billing_jobs";
    protected static final String PAYMENTS_JOBS = "payments_jobs";

    private static final String FANOUT = "ekbatan-event-fanout";
    private static final String HANDLING = "ekbatan-event-handling";
    private static final String EVENT_JOBS = FANOUT + "," + HANDLING;
    private static final String ORDERS_REPORT = "orders-report";
    private static final String BILLING_REPORT = "billing-report";

    /** Long enough for one scheduler to see the other's rows, wait its one second and delete them. */
    private static final Duration CLEANUP_WAIT = Duration.ofSeconds(30);

    private final String probeName;
    private final DatabaseRegistry orders;
    private final DatabaseRegistry billing;
    private final AbstractRepository<Widget, ?, ?, UUID> ordersWidgets;
    private final AbstractRepository<Widget, ?, ?, UUID> billingWidgets;
    private final ConnectionProvider sharedJobsPool;
    private final ConnectionProvider paymentsJobsPool;
    private final String defaultJobsTable;
    private final List<String> appTables;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final List<JobRegistry> started = new ArrayList<>();

    /**
     * @param probeName "pg", "mysql" or "mariadb".
     * @param orders the orders service's database registry: its event tables under
     *     {@link #ORDERS_EVENTLOG}.
     * @param billing the billing service's database registry: its event tables under
     *     {@link #BILLING_EVENTLOG}.
     * @param ordersWidgets the orders service's widget repository.
     * @param billingWidgets the billing service's widget repository.
     * @param sharedJobsPool a jobs pool on the database both services share.
     * @param paymentsJobsPool a jobs pool on a database with no {@code scheduled_tasks} in its
     *     default place; the table exists only under {@link #PAYMENTS_JOBS}.
     * @param defaultJobsTable the shared database's unqualified {@code scheduled_tasks}, as a
     *     qualified name {@link #connect()} can read ({@code public.scheduled_tasks}).
     * @param appTables the services' own tables, emptied before each test.
     */
    protected BaseJobsSchemaIntegrationTest(
            String probeName,
            DatabaseRegistry orders,
            DatabaseRegistry billing,
            AbstractRepository<Widget, ?, ?, UUID> ordersWidgets,
            AbstractRepository<Widget, ?, ?, UUID> billingWidgets,
            ConnectionProvider sharedJobsPool,
            ConnectionProvider paymentsJobsPool,
            String defaultJobsTable,
            List<String> appTables) {
        this.probeName = probeName;
        this.orders = orders;
        this.billing = billing;
        this.ordersWidgets = ordersWidgets;
        this.billingWidgets = billingWidgets;
        this.sharedJobsPool = sharedJobsPool;
        this.paymentsJobsPool = paymentsJobsPool;
        this.defaultJobsTable = defaultJobsTable;
        this.appTables = List.copyOf(appTables);
    }

    /** {@return a new connection, outside Ekbatan, that can read every schema the test uses} */
    protected abstract Connection connect() throws SQLException;

    @BeforeEach
    void emptyTheTables() throws Exception {
        try (var conn = connect();
                var stmt = conn.createStatement()) {
            for (var table : List.of(defaultJobsTable, jobsTable(ORDERS_JOBS), jobsTable(BILLING_JOBS))) {
                stmt.execute("DELETE FROM " + table);
            }
            for (var schema : List.of(ORDERS_EVENTLOG, BILLING_EVENTLOG)) {
                stmt.execute("DELETE FROM " + schema + ".event_notifications");
                stmt.execute("DELETE FROM " + schema + ".events");
            }
            for (var table : appTables) {
                stmt.execute("DELETE FROM " + table);
            }
        }
    }

    @AfterEach
    void stopTheSchedulers() {
        started.forEach(JobRegistry::stop);
        started.clear();
    }

    /** Step 0, the problem: the second service's event jobs never run, so its events wait forever. */
    @Test
    void without_the_setting_the_second_services_event_jobs_never_run() throws Exception {
        // GIVEN - orders starts first and its event jobs take the shared rows
        var ordersHandler = new WidgetCreatedEmailHandler();
        var billingHandler = new WidgetCreatedEmailHandler();
        start(eventJobs(orders, ordersHandler, null));
        await().atMost(Duration.ofSeconds(10)).until(() -> pickedCount(defaultJobsTable) == 2);

        // WHEN - billing starts on the same table, and each writes an event
        start(eventJobs(billing, billingHandler, null));
        var shared = taskNames(defaultJobsTable);
        createWidget(orders, ordersWidgets, "orders-widget");
        createWidget(billing, billingWidgets, "billing-widget");

        // THEN - one row per event job for both services, and only orders' event is handled
        await().atMost(Duration.ofSeconds(10)).until(() -> ordersHandler.callCount() == 1);
        Thread.sleep(3_000);
        probe("without.rows_in_default", shared);
        probe("without.orders_event_handled", yesNo(ordersHandler.callCount() == 1));
        probe("without.billing_event_handled", yesNo(billingHandler.callCount() > 0));
        assertThat(shared).isEqualTo(EVENT_JOBS);
        assertThat(billingHandler.callCount()).isZero();
        assertThat(count("SELECT COUNT(*) FROM " + BILLING_EVENTLOG + ".events WHERE delivered = FALSE"))
                .isEqualTo(1);
    }

    @Test
    void with_the_setting_each_service_runs_its_own_event_jobs() throws Exception {
        // GIVEN
        var ordersHandler = new WidgetCreatedEmailHandler();
        var billingHandler = new WidgetCreatedEmailHandler();
        start(eventJobs(orders, ordersHandler, ORDERS_JOBS));
        await().atMost(Duration.ofSeconds(10)).until(() -> pickedCount(jobsTable(ORDERS_JOBS)) == 2);

        // WHEN
        start(eventJobs(billing, billingHandler, BILLING_JOBS));
        createWidget(orders, ordersWidgets, "orders-widget");
        createWidget(billing, billingWidgets, "billing-widget");

        // THEN - each service's event jobs are in its own schema, and both events are handled
        await().atMost(Duration.ofSeconds(10))
                .until(() -> ordersHandler.callCount() == 1 && billingHandler.callCount() == 1);
        var inDefault = taskNames(defaultJobsTable);
        var inOrders = taskNames(jobsTable(ORDERS_JOBS));
        var inBilling = taskNames(jobsTable(BILLING_JOBS));
        probe("with.rows_in_default", inDefault);
        probe("with.rows_in_orders_jobs", inOrders);
        probe("with.rows_in_billing_jobs", inBilling);
        probe("with.orders_event_handled", yesNo(ordersHandler.callCount() == 1));
        probe("with.billing_event_handled", yesNo(billingHandler.callCount() == 1));
        assertThat(inDefault).isEqualTo("-");
        assertThat(inOrders).isEqualTo(EVENT_JOBS);
        assertThat(inBilling).isEqualTo(EVENT_JOBS);
        assertThat(ordersHandler.received()).extracting(e -> e.name).containsExactly("orders-widget");
        assertThat(billingHandler.received()).extracting(e -> e.name).containsExactly("billing-widget");
    }

    /**
     * Step 0, the problem: billing's scheduler deletes the orders job it doesn't know, and that job
     * never runs again.
     */
    @Test
    void without_the_setting_one_service_deletes_the_other_services_job() throws Exception {
        // GIVEN
        var ordersRuns = new AtomicInteger();
        start(reportJob(ORDERS_REPORT, ordersRuns, null, false));
        start(reportJob(BILLING_REPORT, new AtomicInteger(), null, true));
        await().atMost(Duration.ofSeconds(10)).until(() -> ordersRuns.get() > 0);

        // WHEN - billing has seen orders-report unknown for longer than its limit
        await().atMost(CLEANUP_WAIT).pollInterval(Duration.ofMillis(200)).until(() -> taskNames(defaultJobsTable)
                .equals(BILLING_REPORT));

        // THEN - orders-report's row is gone and it stops running
        var runsAtDeletion = ordersRuns.get();
        Thread.sleep(3_000);
        var deleted = ordersRuns.get() <= runsAtDeletion + 1;
        probe("without.orders_report_deleted_by_billing", yesNo(deleted));
        assertThat(deleted).isTrue();
    }

    @Test
    void with_the_setting_no_service_deletes_the_other_services_job() throws Exception {
        // GIVEN
        var ordersRuns = new AtomicInteger();
        start(reportJob(ORDERS_REPORT, ordersRuns, ORDERS_JOBS, false));
        start(reportJob(BILLING_REPORT, new AtomicInteger(), BILLING_JOBS, true));

        // WHEN - longer than billing took to delete it without the setting
        Thread.sleep(8_000);
        var runsBefore = ordersRuns.get();
        Thread.sleep(2_000);

        // THEN - orders-report's row is still there and it keeps running
        var kept = taskNames(jobsTable(ORDERS_JOBS)).equals(ORDERS_REPORT) && ordersRuns.get() > runsBefore;
        probe("with.orders_report_kept", yesNo(kept));
        assertThat(kept).isTrue();
        assertThat(taskNames(jobsTable(BILLING_JOBS))).isEqualTo(BILLING_REPORT);
        assertThat(taskNames(defaultJobsTable)).isEqualTo("-");
    }

    /**
     * The table only under a schema the connection doesn't look in by default - as an app's own
     * migration leaves it when it creates the table in the app's schema.
     */
    @Test
    void a_table_only_under_a_named_schema_needs_the_setting() {
        // WHEN - left out
        var without = jobRegistry()
                .connectionProvider(paymentsJobsPool)
                .withJob(new CountingJob("payments-report", FixedDelay.ofMillis(200), new AtomicInteger()))
                .registerShutdownHook(false)
                .build();
        String withoutResult;
        try {
            without.start();
            withoutResult = "ok";
        } catch (IllegalStateException e) {
            withoutResult = "fails";
        } finally {
            without.stop();
        }

        // WHEN - set
        var withRuns = new AtomicInteger();
        start(jobRegistry()
                .connectionProvider(paymentsJobsPool)
                .withJob(new CountingJob("payments-report", FixedDelay.ofMillis(200), withRuns))
                .pollInterval(Duration.ofMillis(200))
                .shutdownMaxWait(Duration.ofSeconds(2))
                .registerShutdownHook(false)
                .schema(PAYMENTS_JOBS));
        await().atMost(Duration.ofSeconds(10)).until(() -> withRuns.get() > 0);

        // THEN
        probe("only_named.start_without_setting", withoutResult);
        probe("only_named.start_with_setting", "ok");
        assertThat(withoutResult).isEqualTo("fails");
    }

    @Test
    void a_name_that_breaks_the_rule_is_refused() {
        var builder = jobRegistry()
                .connectionProvider(sharedJobsPool)
                .withJob(new CountingJob("x", FixedDelay.ofMillis(200), new AtomicInteger()))
                .registerShutdownHook(false)
                .schema("Orders");

        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("schema must be 1 to 63 lowercase letters, digits or underscores, not starting with a"
                        + " digit; got 'Orders'")
                .satisfies(e -> probe("rule.message", e.getMessage()));
    }

    // -- the services' job registries ------------------------------------------------------------

    /** Ekbatan's two event jobs for one service, on the shared pool. */
    private JobRegistry.Builder eventJobs(DatabaseRegistry service, WidgetCreatedEmailHandler handler, String schema) {
        var handlers = eventHandlerRegistry().withHandler(handler).build();
        return jobRegistry()
                .connectionProvider(sharedJobsPool)
                .withJob(eventFanoutJob()
                        .databaseRegistry(service)
                        .eventHandlerRegistry(handlers)
                        .pollDelay(Duration.ofMillis(200))
                        .clock(Clock.systemUTC())
                        .build())
                .withJob(eventHandlingJob()
                        .databaseRegistry(service)
                        .eventHandlerRegistry(handlers)
                        .objectMapper(objectMapper)
                        .pollDelay(Duration.ofMillis(200))
                        .clock(Clock.systemUTC())
                        .build())
                .pollInterval(Duration.ofMillis(200))
                .shutdownMaxWait(Duration.ofSeconds(2))
                .registerShutdownHook(false)
                .schema(schema);
    }

    /**
     * One job of a service's own, on the shared pool. {@code quickCleanup}: db-scheduler's
     * unknown-task cleanup shortened from 14 days to one second, with a one-second heartbeat so it
     * looks every two seconds.
     */
    private JobRegistry.Builder reportJob(String name, AtomicInteger runs, String schema, boolean quickCleanup) {
        var builder = jobRegistry()
                .connectionProvider(sharedJobsPool)
                .withJob(new CountingJob(name, FixedDelay.ofMillis(200), runs))
                .pollInterval(Duration.ofMillis(200))
                .shutdownMaxWait(Duration.ofSeconds(2))
                .registerShutdownHook(false)
                .schema(schema);
        if (quickCleanup) {
            builder.heartbeatInterval(Duration.ofSeconds(1))
                    .customizeScheduler(scheduler -> scheduler.deleteUnresolvedAfter(Duration.ofSeconds(1)));
        }
        return builder;
    }

    private void start(JobRegistry.Builder builder) {
        var registry = builder.build();
        registry.start();
        started.add(registry);
    }

    private void createWidget(DatabaseRegistry service, AbstractRepository<Widget, ?, ?, UUID> widgets, String name)
            throws Exception {
        var clock = Clock.systemUTC();
        actionExecutor()
                .namespace("test.jobs_schema")
                .databaseRegistry(service)
                .objectMapper(objectMapper)
                .clock(clock)
                .repositoryRegistry(repositoryRegistry()
                        .withModelRepository(Widget.class, widgets)
                        .build())
                .actionRegistry(actionRegistry()
                        .withAction(WidgetCreateAction.class, new WidgetCreateAction(clock))
                        .build())
                .build()
                .execute(
                        () -> "tester",
                        WidgetCreateAction.class,
                        new WidgetCreateAction.Params(ShardIdentifier.DEFAULT, name, "red"));
    }

    /** A job that only counts its runs. */
    protected static final class CountingJob extends DistributedJob {

        private final String name;
        private final Schedule schedule;
        private final AtomicInteger runs;

        CountingJob(String name, Schedule schedule, AtomicInteger runs) {
            this.name = name;
            this.schedule = schedule;
            this.runs = runs;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public Schedule schedule() {
            return schedule;
        }

        @Override
        public void execute(ExecutionContext ctx) {
            runs.incrementAndGet();
        }
    }

    // -- reading the tables -------------------------------------------------------------------

    private static String jobsTable(String schema) {
        return schema + ".scheduled_tasks";
    }

    /** The distinct task names in {@code table}, sorted and comma-separated; {@code -} for none. */
    private String taskNames(String table) throws SQLException {
        var names = new ArrayList<String>();
        try (var conn = connect();
                var stmt = conn.createStatement();
                var rs = stmt.executeQuery("SELECT DISTINCT task_name FROM " + table + " ORDER BY task_name")) {
            while (rs.next()) {
                names.add(rs.getString(1));
            }
        }
        return names.isEmpty() ? "-" : String.join(",", names);
    }

    private long pickedCount(String table) throws SQLException {
        return count("SELECT COUNT(*) FROM " + table + " WHERE picked = TRUE");
    }

    private static String yesNo(boolean value) {
        return value ? "yes" : "no";
    }

    private void probe(String key, Object value) {
        System.out.println("PROBE " + probeName + "." + key + ": " + value);
    }

    private long count(String sql) throws SQLException {
        try (var conn = connect();
                var stmt = conn.createStatement();
                var rs = stmt.executeQuery(sql)) {
            assertThat(rs.next()).as(sql).isTrue();
            return rs.getLong(1);
        }
    }

    // -- setup helpers for the subclasses ------------------------------------------------------

    /**
     * Creates {@code scheduled_tasks} from this module's own migration: unqualified when
     * {@code schema} is null, otherwise under {@code schema}, which must already exist.
     */
    protected static void createJobsTable(Connection conn, String schema) throws Exception {
        var script = migration("V0006__create_scheduled_tasks.sql");
        run(conn, schema == null ? script : script.replaceAll("\\bscheduled_tasks\\b", jobsTable(schema)));
    }

    /** Creates {@code events} and {@code event_notifications} under {@code schema}. */
    protected static void createEventTables(Connection conn, String schema) throws Exception {
        BaseEventlogSchemaIntegrationTest.createEventTables(conn, schema);
    }

    /** Creates the app's {@code widgets} table on {@code conn}'s database. */
    protected static void createWidgetsTable(Connection conn) throws Exception {
        BaseEventlogSchemaIntegrationTest.createWidgetsTable(conn);
    }

    private static String migration(String file) throws IOException {
        try (InputStream in = BaseJobsSchemaIntegrationTest.class.getResourceAsStream("/db/migration/" + file)) {
            if (in == null) {
                throw new IllegalStateException("No migration " + file);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    /** Runs a script of {@code ;}-separated statements, skipping {@code --} comment lines. */
    protected static void run(Connection conn, String script) throws SQLException {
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
