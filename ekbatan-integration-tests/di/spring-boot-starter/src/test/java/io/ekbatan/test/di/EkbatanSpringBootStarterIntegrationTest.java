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
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * End-to-end smoke test for the {@code ekbatan-di:spring-boot-starter}.
 *
 * <p>Boots a real {@code @SpringBootApplication} context against a Testcontainers Postgres,
 * letting the auto-config discover {@code @EkbatanAction} {@link WidgetCreateAction},
 * {@code @EkbatanRepository} {@link WidgetRepository}, and {@code @EkbatanEventHandler}
 * {@link WidgetCreatedCounterHandler} (all from the {@code di:shared} module) via classpath
 * scan, then runs the action through {@link ActionExecutor#execute(java.security.Principal,
 * Class, Object)} and asserts both:
 *
 * <ol>
 *   <li>The widget is persisted and can be fetched via the autowired repository.</li>
 *   <li>The event handler is invoked asynchronously after the fan-out and handling jobs run.</li>
 * </ol>
 *
 * <p>This is the only place where the full wiring graph is exercised: classpath scan -> Spring DI
 * of repository and handler -> {@code AutowireCapableBeanFactory.createBean} for the action's
 * singleton -> real {@code DatabaseRegistry} with a Hikari pool -> {@code SingleTableJsonEventPersister}
 * writing to {@code eventlog.events} -> {@code EventFanoutJob} writing
 * {@code eventlog.event_notifications} rows -> {@code EventHandlingJob} draining them and
 * invoking the handler -> repository fetching from the real {@code widgets} table.
 *
 * <p>For test simplicity the scheduler's {@code jobsConfig} pool points at the same Postgres
 * as the app data - the {@code scheduled_tasks} table lives alongside {@code widgets} and
 * {@code eventlog.*}. Production deployments should typically use a dedicated scheduler
 * database; that's a separate, more elaborate integration test (deferred).
 */
@SpringBootTest(
        classes = {EkbatanSpringBootTestApp.class, TestcontainersConfiguration.class},
        properties = {
            "ekbatan.namespace=test.spring",
            // Sharding - single shard. Container-dependent jdbcUrl/username/password
            // come from the DynamicPropertyRegistrar in TestcontainersConfiguration.
            "ekbatan.sharding.defaultShard.group=0",
            "ekbatan.sharding.defaultShard.member=0",
            "ekbatan.sharding.groups[0].group=0",
            "ekbatan.sharding.groups[0].name=default",
            "ekbatan.sharding.groups[0].members[0].member=0",
            "ekbatan.sharding.groups[0].members[0].configs.primaryConfig.maximumPoolSize=5",
            "ekbatan.sharding.groups[0].members[0].configs.jobsConfig.maximumPoolSize=4",
            // Tighten poll intervals so the test doesn't sit idle for default waits.
            "ekbatan.local-event-handler.fanout-poll-delay=PT0.2S",
            "ekbatan.local-event-handler.handling-poll-delay=PT0.2S",
            "ekbatan.jobs.polling-interval=PT1S",
            "ekbatan.jobs.shutdown-max-wait=PT5S",
            // Opt in to the in-process handling job (off by default).
            // Read by @ConditionalOnProperty during bean definition phase, which is
            // BEFORE DynamicPropertyRegistrar runs - must be set here, not the registrar.
            "ekbatan.local-event-handler.handling.enabled=true",
        })
class EkbatanSpringBootStarterIntegrationTest {

    @Autowired
    ActionExecutor executor;

    @Autowired
    WidgetRepository widgetRepository;

    @Autowired
    WidgetCreatedCounterHandler counterHandler;

    @Autowired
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

    @Autowired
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
            assertThat(rows.getString(1)).isEqualTo("ekbatan-spring-di");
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

    @Autowired
    ShardingConfig shardingConfig;

    @Test
    void the_pool_durations_from_the_configuration_file_are_read_as_iso_8601() {
        // GIVEN - idle-timeout: PT5M, pool-timeout: PT5S, max-lifetime: PT20M and
        // leak-detection-threshold: PT30S in this app's configuration file

        // WHEN
        var primary = shardingConfig.groups.get(0).members.get(0).primaryConfig();

        // THEN - held as the milliseconds the pool takes
        assertThat(primary.idleTimeout).contains(300_000L);
        assertThat(primary.poolTimeout).isEqualTo(5_000L);
        assertThat(primary.maxLifetime).isEqualTo(1_200_000L);
        assertThat(primary.leakDetectionThreshold).contains(30_000L);
    }

    @Autowired
    WidgetBookedHandler bookedHandler;

    @Test
    void a_time_with_an_offset_reaches_the_handler_in_utc() throws Exception {
        // GIVEN - a pickup at 2 pm on a clock 3:30 ahead of UTC
        var pickupAt = OffsetDateTime.parse("2026-03-14T14:00:00+03:30");

        // WHEN
        executor.execute(
                () -> "test-user", WidgetBookAction.class, new WidgetBookAction.Params("booked-spring", pickupAt));

        // THEN - the same moment, moved to UTC: Spring Boot's own JSON mapper adjusts dates to its time zone (Jackson's
        // default)
        await().atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(200))
                .until(() -> bookedHandler.pickupAt("booked-spring").isPresent());
        var received = bookedHandler.pickupAt("booked-spring").orElseThrow();
        System.out.println("PROBE spring.pickupAt: " + received);
        assertThat(received).isEqualTo(OffsetDateTime.parse("2026-03-14T10:30:00Z"));
    }
}
