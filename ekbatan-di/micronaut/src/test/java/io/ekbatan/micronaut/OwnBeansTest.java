package io.ekbatan.micronaut;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.kagkarlsson.scheduler.task.ExecutionContext;
import com.github.kagkarlsson.scheduler.task.schedule.Schedule;
import com.github.kagkarlsson.scheduler.task.schedule.Schedules;
import io.ekbatan.core.action.ActionExecutor;
import io.ekbatan.core.action.ActionRegistry;
import io.ekbatan.core.config.DataSourceConfig;
import io.ekbatan.core.persistence.ConnectionProvider;
import io.ekbatan.core.repository.RepositoryRegistry;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.distributedjobs.DistributedJob;
import io.ekbatan.distributedjobs.JobRegistry;
import io.ekbatan.distributedjobs.config.JobsConfig;
import io.ekbatan.events.localeventhandler.EventHandlerRegistry;
import io.ekbatan.events.localeventhandler.config.LocalEventHandlerConfig;
import io.ekbatan.events.localeventhandler.job.EventFanoutJob;
import io.ekbatan.events.localeventhandler.job.EventHandlingJob;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Bean;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.env.PropertySource;
import io.micronaut.inject.qualifiers.Qualifiers;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import java.lang.reflect.Field;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * Every bean the Spring starter lets an application replace ({@code @ConditionalOnMissingBean})
 * can be replaced here too: the application's own bean is the one handed out, and the one this
 * module's other beans are built with. One test per bean, each switching on only that own bean.
 *
 * <p>A real bean container is started, without a database (the pools are lazy and the jobs are
 * not started - see {@link NoJobsAtStartup}). What a bean was built with is read from its fields.
 */
class OwnBeansTest {

    private static final String SWITCH = "ekbatan-test.own-bean";
    private static final String JOBS = "ekbatanJobsConnectionProvider";

    /** The own bean each factory below made, by switch value; read back by the tests. */
    static final Map<String, Object> MADE = new ConcurrentHashMap<>();

    private static Map<String, Object> keys(String ownBean, boolean withJobsDatabase) {
        var p = new LinkedHashMap<String, Object>();
        p.put("ekbatan.namespace", "test.micronaut");
        p.put("ekbatan.sharding.default-shard.group", "0");
        p.put("ekbatan.sharding.default-shard.member", "0");
        p.put("ekbatan.sharding.groups[0].group", "0");
        p.put("ekbatan.sharding.groups[0].name", "default");
        p.put("ekbatan.sharding.groups[0].members[0].member", "0");
        p.put(
                "ekbatan.sharding.groups[0].members[0].configs.primary-config.jdbc-url",
                "jdbc:postgresql://keys:5432/db");
        if (withJobsDatabase) {
            p.put(
                    "ekbatan.sharding.groups[0].members[0].configs.jobs-config.jdbc-url",
                    "jdbc:postgresql://keys:5432/db");
        }
        p.put("ekbatan.local-event-handler.handling.enabled", "true");
        p.put(NoJobsAtStartup.SWITCH, "true");
        p.put(SWITCH, ownBean);
        return p;
    }

    private static void withOwn(String ownBean, Consumer<ApplicationContext> body) {
        withOwn(ownBean, true, body);
    }

    private static void withOwn(String ownBean, boolean withJobsDatabase, Consumer<ApplicationContext> body) {
        withOwn(ownBean, withJobsDatabase, Map.of(), body);
    }

    private static void withOwn(
            String ownBean, boolean withJobsDatabase, Map<String, Object> more, Consumer<ApplicationContext> body) {
        MADE.clear();
        var keys = keys(ownBean, withJobsDatabase);
        keys.putAll(more);
        try (var ctx = ApplicationContext.builder()
                .propertySources(PropertySource.of("test", keys))
                .start()) {
            body.accept(ctx);
        }
    }

    private static Object made(String ownBean) {
        return MADE.get(ownBean);
    }

    /** The value of a private field, looked up through the class hierarchy. */
    static Object field(Object target, String name) {
        for (Class<?> c = target.getClass(); c != null; c = c.getSuperclass()) {
            try {
                Field f = c.getDeclaredField(name);
                f.setAccessible(true);
                return f.get(target);
            } catch (NoSuchFieldException e) {
                // keep looking in the superclass
            } catch (IllegalAccessException e) {
                throw new IllegalStateException(e);
            }
        }
        throw new IllegalArgumentException("No field " + name + " on " + target.getClass());
    }

    private static List<Object> jobsOfType(ApplicationContext ctx, Class<? extends DistributedJob> type) {
        return ctx.getBeansOfType(DistributedJob.class).stream()
                .filter(type::isInstance)
                .map(Object.class::cast)
                .toList();
    }

    @Test
    void clock() {
        withOwn("clock", ctx -> {
            var bean = ctx.getBean(Clock.class);
            var own = made("clock");
            assertThat(bean).isNotNull().isSameAs(own);
            assertThat(field(ctx.getBean(ActionExecutor.class), "clock")).isSameAs(own);
            assertThat(field(ctx.getBean(EventFanoutJob.class), "clock")).isSameAs(own);
            assertThat(field(ctx.getBean(EventHandlingJob.class), "clock")).isSameAs(own);
        });
    }

    @Test
    void json_mapper() {
        withOwn("json-mapper", ctx -> {
            var bean = ctx.getBean(JsonMapper.class);
            var own = made("json-mapper");
            assertThat(bean).isNotNull().isSameAs(own);
            assertThat(field(ctx.getBean(ActionExecutor.class).eventPersister, "objectMapper"))
                    .isSameAs(own);
            assertThat(field(ctx.getBean(EventHandlingJob.class), "objectMapper"))
                    .isSameAs(own);
        });
    }

    @Test
    void jobs_config() {
        // the key is set too: the app's own bean, which names no schema, wins over it
        withOwn("jobs-config", true, Map.of("ekbatan.jobs.schema", "orders_jobs"), ctx -> {
            assertThat(ctx.getBean(JobsConfig.class)).isNotNull().isSameAs(made("jobs-config"));
            var registry = ctx.getBean(JobRegistry.class);
            assertThat(field(field(registry, "scheduler"), "shutdownMaxWait")).isEqualTo(Duration.ofSeconds(7));
            assertThat(field(registry, "tableName")).isEqualTo("scheduled_tasks");
        });
    }

    /** {@code ekbatan.jobs.schema} reaches the registry: its jobs table is the one under that schema. */
    @Test
    void the_jobs_schema_key_names_the_registrys_table() {
        withOwn("none", true, Map.of("ekbatan.jobs.schema", "orders_jobs"), ctx -> assertThat(
                        field(ctx.getBean(JobRegistry.class), "tableName"))
                .isEqualTo("orders_jobs.scheduled_tasks"));
        withOwn("none", ctx -> assertThat(field(ctx.getBean(JobRegistry.class), "tableName"))
                .isEqualTo("scheduled_tasks"));
    }

    @Test
    void a_jobs_schema_breaking_the_rule_fails_startup_saying_why() {
        assertThatThrownBy(() -> withOwn(
                        "none", true, Map.of("ekbatan.jobs.schema", "Orders"), ctx -> ctx.getBean(JobRegistry.class)))
                .rootCause()
                .hasMessage("schema must be 1 to 63 lowercase letters, digits or underscores, not starting with a"
                        + " digit; got 'Orders'");
    }

    @Test
    void local_event_handler_config() {
        withOwn("local-event-handler-config", ctx -> {
            assertThat(ctx.getBean(LocalEventHandlerConfig.class))
                    .isNotNull()
                    .isSameAs(made("local-event-handler-config"));
            assertThat(field(ctx.getBean(EventFanoutJob.class), "pollDelay")).isEqualTo(Duration.ofMillis(700));
            assertThat(field(ctx.getBean(EventHandlingJob.class), "pollDelay")).isEqualTo(Duration.ofMillis(800));
        });
    }

    @Test
    void repository_registry() {
        withOwn("repository-registry", ctx -> {
            var bean = ctx.getBean(RepositoryRegistry.class);
            var own = made("repository-registry");
            assertThat(bean).isNotNull().isSameAs(own);
            assertThat(field(ctx.getBean(ActionExecutor.class), "repositoryRegistry"))
                    .isSameAs(own);
        });
    }

    @Test
    void action_registry() {
        withOwn("action-registry", ctx -> {
            var bean = ctx.getBean(ActionRegistry.class);
            var own = made("action-registry");
            assertThat(bean).isNotNull().isSameAs(own);
            assertThat(field(ctx.getBean(ActionExecutor.class), "actionRegistry"))
                    .isSameAs(own);
        });
    }

    @Test
    void action_executor() {
        withOwn(
                "action-executor",
                ctx -> assertThat(ctx.getBean(ActionExecutor.class)).isNotNull().isSameAs(made("action-executor")));
    }

    @Test
    void jobs_connection_provider() {
        // No jobs database in the keys: the module's own provider would refuse to start
        withOwn("jobs-connection-provider", false, ctx -> {
            assertThat(ctx.getBean(ConnectionProvider.class, Qualifiers.byName(JOBS)))
                    .isNotNull()
                    .isSameAs(made("jobs-connection-provider"));
            assertThat(ctx.getBean(JobRegistry.class)).isNotNull();
        });
    }

    @Test
    void an_unnamed_connection_provider_of_the_apps_leaves_the_jobs_one_alone() {
        withOwn("unnamed-connection-provider", ctx -> {
            var bean = ctx.getBean(ConnectionProvider.class);
            var own = made("unnamed-connection-provider");
            assertThat(bean).isNotNull().isSameAs(own);
            assertThat(ctx.getBean(ConnectionProvider.class, Qualifiers.byName(JOBS)))
                    .isNotSameAs(own);
        });
    }

    @Test
    void job_registry() {
        withOwn(
                "job-registry",
                ctx -> assertThat(ctx.getBean(JobRegistry.class)).isNotNull().isSameAs(made("job-registry")));
    }

    @Test
    void event_handler_registry() {
        withOwn("event-handler-registry", ctx -> {
            var bean = ctx.getBean(EventHandlerRegistry.class);
            var own = made("event-handler-registry");
            assertThat(bean).isNotNull().isSameAs(own);
            assertThat(field(ctx.getBean(EventFanoutJob.class), "eventHandlerRegistry"))
                    .isSameAs(own);
            assertThat(field(ctx.getBean(EventHandlingJob.class), "eventHandlerRegistry"))
                    .isSameAs(own);
        });
    }

    @Test
    void event_fanout_job() {
        withOwn("event-fanout-job", ctx -> {
            var bean = ctx.getBean(EventFanoutJob.class);
            var own = (EventFanoutJob) made("event-fanout-job");
            assertThat(bean).isNotNull().isSameAs(own);
            assertThat(jobsOfType(ctx, EventFanoutJob.class)).containsExactly((Object) own);
            @SuppressWarnings("unchecked")
            var names = (List<String>) field(ctx.getBean(JobRegistry.class), "jobNames");
            assertThat(names).containsOnlyOnce(own.name());
        });
    }

    @Test
    void event_handling_job() {
        withOwn("event-handling-job", ctx -> {
            var bean = ctx.getBean(EventHandlingJob.class);
            var own = (EventHandlingJob) made("event-handling-job");
            assertThat(bean).isNotNull().isSameAs(own);
            assertThat(jobsOfType(ctx, EventHandlingJob.class)).containsExactly((Object) own);
            @SuppressWarnings("unchecked")
            var names = (List<String>) field(ctx.getBean(JobRegistry.class), "jobNames");
            assertThat(names).containsOnlyOnce(own.name());
        });
    }

    @Test
    void a_job_of_the_apps_own_leaves_the_two_event_jobs_in_place() {
        withOwn("unrelated-job", ctx -> {
            assertThat(jobsOfType(ctx, EventFanoutJob.class)).hasSize(1);
            assertThat(jobsOfType(ctx, EventHandlingJob.class)).hasSize(1);
            var own = (DistributedJob) made("unrelated-job");
            @SuppressWarnings("unchecked")
            var names = (List<String>) field(ctx.getBean(JobRegistry.class), "jobNames");
            assertThat(names)
                    .contains(
                            own.name(),
                            ctx.getBean(EventFanoutJob.class).name(),
                            ctx.getBean(EventHandlingJob.class).name());
        });
    }

    @Test
    void without_own_beans_this_module_makes_each_one() {
        withOwn("none", ctx -> {
            for (var type : List.of(
                    Clock.class,
                    JsonMapper.class,
                    JobsConfig.class,
                    LocalEventHandlerConfig.class,
                    RepositoryRegistry.class,
                    ActionRegistry.class,
                    ActionExecutor.class,
                    JobRegistry.class,
                    EventHandlerRegistry.class,
                    EventFanoutJob.class,
                    EventHandlingJob.class)) {
                assertThat(ctx.getBeanDefinitions(type))
                        .as(type.getSimpleName())
                        .hasSize(1);
                assertThat(ctx.getBean(type)).as(type.getSimpleName()).isNotNull();
            }
            assertThat(ctx.getBean(ConnectionProvider.class, Qualifiers.byName(JOBS)))
                    .isNotNull();
            assertThat(jobsOfType(ctx, EventFanoutJob.class)).hasSize(1);
            assertThat(jobsOfType(ctx, EventHandlingJob.class)).hasSize(1);
            assertThat(MADE).isEmpty();
        });
    }

    @Test
    void the_handling_job_still_needs_its_switch() {
        MADE.clear();
        var p = keys("none", true);
        p.remove("ekbatan.local-event-handler.handling.enabled");
        try (var ctx = ApplicationContext.builder()
                .propertySources(PropertySource.of("test", p))
                .start()) {
            assertThat(ctx.containsBean(EventHandlingJob.class)).isFalse();
            assertThat(ctx.containsBean(EventFanoutJob.class)).isTrue();
        }
    }

    private static <T> T remember(String ownBean, T bean) {
        MADE.put(ownBean, bean);
        return bean;
    }

    private static ConnectionProvider aPool() {
        return ConnectionProvider.hikariConnectionProvider(DataSourceConfig.Builder.dataSourceConfig()
                .jdbcUrl("jdbc:postgresql://own:5432/db")
                .build());
    }

    @Factory
    @Requires(property = SWITCH, value = "clock")
    static class OwnClock {
        @Bean
        @Singleton
        Clock ownClock() {
            return remember("clock", Clock.fixed(Instant.parse("2030-01-02T03:04:05Z"), ZoneOffset.UTC));
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "json-mapper")
    static class OwnJsonMapper {
        @Bean
        @Singleton
        JsonMapper ownJsonMapper() {
            return remember("json-mapper", JsonMapper.builder().build());
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "jobs-config")
    static class OwnJobsConfig {
        @Bean
        @Singleton
        JobsConfig ownJobsConfig() {
            return remember(
                    "jobs-config",
                    JobsConfig.jobsConfig()
                            .shutdownMaxWait(Duration.ofSeconds(7))
                            .build());
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "local-event-handler-config")
    static class OwnLocalEventHandlerConfig {
        @Bean
        @Singleton
        LocalEventHandlerConfig ownLocalEventHandlerConfig() {
            return remember(
                    "local-event-handler-config",
                    LocalEventHandlerConfig.localEventHandlerConfig()
                            .fanoutPollDelay(Duration.ofMillis(700))
                            .handlingPollDelay(Duration.ofMillis(800))
                            .handling(LocalEventHandlerConfig.HandlingConfig.handlingConfig()
                                    .enabled(true)
                                    .build())
                            .build());
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "repository-registry")
    static class OwnRepositoryRegistry {
        @Bean
        @Singleton
        RepositoryRegistry ownRepositoryRegistry() {
            return remember(
                    "repository-registry",
                    RepositoryRegistry.Builder.repositoryRegistry().build());
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "action-registry")
    static class OwnActionRegistry {
        @Bean
        @Singleton
        ActionRegistry ownActionRegistry() {
            return remember(
                    "action-registry", ActionRegistry.Builder.actionRegistry().build());
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "action-executor")
    static class OwnActionExecutor {
        @Bean
        @Singleton
        ActionExecutor ownActionExecutor(
                DatabaseRegistry databaseRegistry,
                ActionRegistry actionRegistry,
                RepositoryRegistry repositoryRegistry,
                JsonMapper jsonMapper,
                Clock clock) {
            return remember(
                    "action-executor",
                    ActionExecutor.Builder.actionExecutor()
                            .namespace("own.executor")
                            .databaseRegistry(databaseRegistry)
                            .actionRegistry(actionRegistry)
                            .repositoryRegistry(repositoryRegistry)
                            .objectMapper(jsonMapper)
                            .clock(clock)
                            .build());
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "jobs-connection-provider")
    static class OwnJobsConnectionProvider {
        @Bean(preDestroy = "close")
        @Singleton
        @Named(JOBS)
        ConnectionProvider ownJobsConnectionProvider() {
            return remember("jobs-connection-provider", aPool());
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "unnamed-connection-provider")
    static class OwnUnnamedConnectionProvider {
        @Bean(preDestroy = "close")
        @Singleton
        ConnectionProvider ownConnectionProvider() {
            return remember("unnamed-connection-provider", aPool());
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "job-registry")
    static class OwnJobRegistry {
        @Bean
        @Singleton
        JobRegistry ownJobRegistry(@Named(JOBS) ConnectionProvider jobsConnectionProvider, List<DistributedJob> jobs) {
            return remember(
                    "job-registry",
                    JobRegistry.jobRegistry()
                            .connectionProvider(jobsConnectionProvider)
                            .registerShutdownHook(false)
                            .withJobs(jobs)
                            .build());
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "event-handler-registry")
    static class OwnEventHandlerRegistry {
        @Bean
        @Singleton
        EventHandlerRegistry ownEventHandlerRegistry() {
            return remember(
                    "event-handler-registry",
                    EventHandlerRegistry.eventHandlerRegistry().build());
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "unrelated-job")
    static class OwnUnrelatedJob {
        @Bean
        @Singleton
        DistributedJob ownJob() {
            return remember("unrelated-job", new DistributedJob() {
                @Override
                public String name() {
                    return "own-report-job";
                }

                @Override
                public Schedule schedule() {
                    return Schedules.fixedDelay(Duration.ofHours(1));
                }

                @Override
                public void execute(ExecutionContext ctx) {}
            });
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "event-fanout-job")
    static class OwnEventFanoutJob {
        @Bean
        @Singleton
        EventFanoutJob ownEventFanoutJob(DatabaseRegistry databaseRegistry, EventHandlerRegistry handlers) {
            return remember(
                    "event-fanout-job",
                    EventFanoutJob.eventFanoutJob()
                            .databaseRegistry(databaseRegistry)
                            .eventHandlerRegistry(handlers)
                            .clock(Clock.systemUTC())
                            .build());
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "event-handling-job")
    static class OwnEventHandlingJob {
        @Bean
        @Singleton
        EventHandlingJob ownEventHandlingJob(
                DatabaseRegistry databaseRegistry, EventHandlerRegistry handlers, JsonMapper jsonMapper) {
            return remember(
                    "event-handling-job",
                    EventHandlingJob.eventHandlingJob()
                            .databaseRegistry(databaseRegistry)
                            .eventHandlerRegistry(handlers)
                            .objectMapper(jsonMapper)
                            .clock(Clock.systemUTC())
                            .build());
        }
    }
}
