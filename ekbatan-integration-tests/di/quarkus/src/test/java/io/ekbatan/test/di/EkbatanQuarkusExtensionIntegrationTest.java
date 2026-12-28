package io.ekbatan.test.di;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.ekbatan.core.action.ActionExecutor;
import io.ekbatan.core.config.ShardingConfig;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.core.shard.ShardIdentifier;
import io.ekbatan.test.di.shared.widget.action.WidgetBookAction;
import io.ekbatan.test.di.shared.widget.action.WidgetCreateAction;
import io.ekbatan.test.di.shared.widget.handler.WidgetBookedHandler;
import io.ekbatan.test.di.shared.widget.handler.WidgetCreatedCounterHandler;
import io.ekbatan.test.di.shared.widget.handler.WidgetCreatedSlowHandler;
import io.ekbatan.test.di.shared.widget.models.WidgetState;
import io.ekbatan.test.di.shared.widget.repository.WidgetRepository;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * End-to-end smoke test for the Ekbatan Quarkus extension.
 *
 * <p>Boots a real {@code @QuarkusTest} application against a Testcontainers Postgres
 * (configured via {@link PostgresTestResource}) and lets the extension's deployment-time build
 * step ({@code EkbatanProcessor#discoverEkbatanBeans}) discover the {@code @EkbatanAction}
 * {@link WidgetCreateAction}, {@code @EkbatanRepository} {@link WidgetRepository}, and
 * {@code @EkbatanEventHandler} {@link WidgetCreatedCounterHandler} via the Jandex index.
 *
 * <p>Asserts that:
 *
 * <ol>
 *   <li>The widget is persisted by {@link ActionExecutor#execute} and can be fetched via the
 *       autowired repository.</li>
 *   <li>The event handler is invoked asynchronously after the fan-out and handling jobs run.</li>
 * </ol>
 *
 * <p>This is the only place the full Quarkus wiring graph is exercised: Jandex discovery -> Arc
 * {@code AdditionalBeanBuildItem} for stereotype singletons -> {@code @ConfigMapping} for flat
 * properties -> {@code EkbatanCoreConfiguration#ekbatanShardingConfig} via Jackson hybrid -> real
 * {@code DatabaseRegistry} with Hikari pool -> {@code SingleTableJsonEventPersister} writing to
 * {@code eventlog.events} -> {@code EventFanoutJob} writing notifications ->
 * {@code EventHandlingJob} draining them and invoking the handler -> repository fetching from
 * the real {@code widgets} table.
 *
 * <p>The {@code handling.enabled=true} flag is set at build time in
 * {@code application.properties} since Quarkus's {@code @IfBuildProperty} reads at jar
 * assembly, not at runtime.
 */
@QuarkusTest
@QuarkusTestResource(value = PostgresTestResource.class, restrictToAnnotatedClass = true)
class EkbatanQuarkusExtensionIntegrationTest {

    @Inject
    ActionExecutor executor;

    @Inject
    WidgetRepository widgetRepository;

    @Inject
    WidgetCreatedCounterHandler counterHandler;

    @Inject
    WidgetCreatedSlowHandler slowHandler;

    @Test
    void the_handler_time_limit_switch_from_the_configuration_file_is_honoured() throws Exception {
        // GIVEN - this app's configuration file sets a one-second handler time limit and turns the
        // limit off; the slow handler takes two seconds for this widget

        // WHEN
        executor.execute(
                () -> "test-user",
                WidgetCreateAction.class,
                new WidgetCreateAction.Params(WidgetCreatedSlowHandler.SLOW_NAME, "grey"));

        // THEN - the call ran to its end, never cut off
        await().atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> {
                    assertThat(slowHandler.finishedNames()).contains(WidgetCreatedSlowHandler.SLOW_NAME);
                    assertThat(counterHandler.handledNames()).contains(WidgetCreatedSlowHandler.SLOW_NAME);
                });
        assertThat(slowHandler.interrupts()).isZero();
    }

    @Test
    void createAction_persists_widget_and_repository_can_fetch_it() throws Exception {
        var created = executor.execute(
                () -> "test-user", WidgetCreateAction.class, new WidgetCreateAction.Params("first widget", "blue"));

        var fetched = widgetRepository.findById(created.id.getValue());

        assertThat(fetched).isPresent();
        assertThat(fetched.get().name).isEqualTo("first widget");
        assertThat(fetched.get().color).isEqualTo("blue");
        assertThat(fetched.get().state).isEqualTo(WidgetState.ACTIVE);
        assertThat(fetched.get().version).isEqualTo(1L);
    }

    @Test
    void event_handler_is_invoked_after_widget_is_created_via_action() throws Exception {
        var beforeCount = counterHandler.callCount();

        var created = executor.execute(
                () -> "test-user", WidgetCreateAction.class, new WidgetCreateAction.Params("handled widget", "red"));

        await().atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> {
                    assertThat(counterHandler.callCount()).isEqualTo(beforeCount + 1);
                    assertThat(counterHandler.handledNames()).contains("handled widget");
                });

        var fetched = widgetRepository.findById(created.id.getValue());
        assertThat(fetched).isPresent();
        assertThat(fetched.get().name).isEqualTo("handled widget");
    }

    @Inject
    DatabaseRegistry databaseRegistry;

    @Test
    void driver_settings_from_the_configuration_file_reach_the_application_connections() throws Exception {
        // GIVEN - data-source-properties in this app's configuration file: ApplicationName, and
        // options, whose value holds spaces and an '='
        var pool = databaseRegistry.transactionManager(ShardIdentifier.of(0, 0)).primaryConnectionProvider;

        // WHEN
        var connection = pool.acquire();
        try (var rows = connection
                .createStatement()
                .executeQuery("SELECT current_setting('application_name'), current_setting('statement_timeout')")) {
            rows.next();

            // THEN - PostgreSQL received both, exactly as written
            assertThat(rows.getString(1)).isEqualTo("ekbatan-quarkus-di");
            assertThat(rows.getString(2)).isEqualTo("4321ms");
        } finally {
            pool.release(connection);
        }
    }

    @Test
    void the_jobs_schema_from_the_configuration_file_holds_the_jobs_rows() throws Exception {
        // GIVEN - jobs schema di_jobs in this app's configuration file, and its table (migration V0005)
        var pool = databaseRegistry.transactionManager(ShardIdentifier.of(0, 0)).primaryConnectionProvider;

        // WHEN
        var connection = pool.acquire();
        try (var stmt = connection.createStatement()) {
            // THEN - the event jobs' rows are in di_jobs.scheduled_tasks; the unqualified table stays empty
            assertThat(taskNames(stmt, "di_jobs.scheduled_tasks"))
                    .contains("ekbatan-event-fanout", "ekbatan-event-handling");
            assertThat(taskNames(stmt, "public.scheduled_tasks")).isEmpty();
        } finally {
            pool.release(connection);
        }
    }

    private static List<String> taskNames(Statement stmt, String table) throws SQLException {
        var names = new ArrayList<String>();
        try (var rows = stmt.executeQuery("SELECT DISTINCT task_name FROM " + table)) {
            while (rows.next()) {
                names.add(rows.getString(1));
            }
        }
        return names;
    }

    @Inject
    ShardingConfig shardingConfig;

    @Test
    void the_pool_durations_from_the_configuration_file_are_read_as_iso_8601() {
        // GIVEN - idle-timeout=PT5M, pool-timeout=PT5S, max-lifetime=PT20M and
        // leak-detection-threshold=PT30S in this app's configuration file

        // WHEN
        var primary = shardingConfig.groups.get(0).members.get(0).primaryConfig();

        // THEN - held as the milliseconds the pool takes
        assertThat(primary.idleTimeout).contains(300_000L);
        assertThat(primary.poolTimeout).isEqualTo(5_000L);
        assertThat(primary.maxLifetime).isEqualTo(1_200_000L);
        assertThat(primary.leakDetectionThreshold).contains(30_000L);
    }

    @Inject
    WidgetBookedHandler bookedHandler;

    @Test
    void a_time_with_an_offset_reaches_the_handler_in_utc() throws Exception {
        // GIVEN - a pickup at 2 pm on a clock 3:30 ahead of UTC
        var pickupAt = OffsetDateTime.parse("2026-03-14T14:00:00+03:30");

        // WHEN
        executor.execute(
                () -> "test-user", WidgetBookAction.class, new WidgetBookAction.Params("booked-quarkus", pickupAt));

        // THEN - the same moment, moved to UTC: the starter's default JSON mapper adjusts dates to its time zone
        // (Jackson's default)
        await().atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(200))
                .until(() -> bookedHandler.pickupAt("booked-quarkus").isPresent());
        var received = bookedHandler.pickupAt("booked-quarkus").orElseThrow();
        System.out.println("PROBE quarkus.pickupAt: " + received);
        assertThat(received).isEqualTo(OffsetDateTime.parse("2026-03-14T10:30:00Z"));
    }
}
