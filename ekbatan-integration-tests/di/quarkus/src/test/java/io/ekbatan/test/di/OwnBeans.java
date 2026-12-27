package io.ekbatan.test.di;

import com.github.kagkarlsson.scheduler.task.ExecutionContext;
import com.github.kagkarlsson.scheduler.task.schedule.Schedule;
import com.github.kagkarlsson.scheduler.task.schedule.Schedules;
import io.ekbatan.core.action.Action;
import io.ekbatan.core.action.ActionExecutor;
import io.ekbatan.core.action.ActionRegistry;
import io.ekbatan.core.persistence.ConnectionProvider;
import io.ekbatan.core.repository.AbstractRepository;
import io.ekbatan.core.repository.RepositoryRegistry;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.distributedjobs.DistributedJob;
import io.ekbatan.distributedjobs.JobRegistry;
import io.ekbatan.distributedjobs.config.JobsConfig;
import io.ekbatan.events.localeventhandler.EventHandler;
import io.ekbatan.events.localeventhandler.EventHandlerRegistry;
import io.ekbatan.events.localeventhandler.config.LocalEventHandlerConfig;
import io.quarkus.arc.All;
import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * An application's own bean for each bean the extension lets an application replace. Each exists
 * only in the test that switches it on through the build property {@value #SWITCH} (see
 * {@link OwnBeanTestBase}); the other tests in this module never see them. Each records the
 * instance it made in {@link #MADE}, so the tests can tell it from the extension's.
 */
public final class OwnBeans {

    public static final String SWITCH = "ekbatan-test.own-bean";
    public static final String JOBS = "ekbatanJobsConnectionProvider";
    public static final Instant FIXED_TIME = Instant.parse("2030-01-02T03:04:05Z");

    public static final Map<String, Object> MADE = new ConcurrentHashMap<>();

    private OwnBeans() {}

    private static <T> T remember(String ownBean, T bean) {
        MADE.put(ownBean, bean);
        return bean;
    }

    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "clock")
    public static class OwnClock {
        @Produces
        @Singleton
        Clock ownClock() {
            return remember("clock", Clock.fixed(FIXED_TIME, ZoneOffset.UTC));
        }
    }

    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "json-mapper")
    public static class OwnJsonMapper {
        @Produces
        @Singleton
        JsonMapper ownJsonMapper() {
            return remember(
                    "json-mapper",
                    JsonMapper.builder()
                            .disable(DateTimeFeature.ADJUST_DATES_TO_CONTEXT_TIME_ZONE)
                            .build());
        }
    }

    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "jobs-config")
    public static class OwnJobsConfig {
        @Produces
        @Singleton
        JobsConfig ownJobsConfig() {
            return remember(
                    "jobs-config",
                    JobsConfig.jobsConfig()
                            .pollingInterval(Duration.ofSeconds(1))
                            .shutdownMaxWait(Duration.ofSeconds(7))
                            .build());
        }
    }

    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "local-event-handler-config")
    public static class OwnLocalEventHandlerConfig {
        @Produces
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

    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "repository-registry")
    public static class OwnRepositoryRegistry {
        @Produces
        @Singleton
        RepositoryRegistry ownRepositoryRegistry(@All List<AbstractRepository<?, ?, ?, ?>> repositories) {
            return remember(
                    "repository-registry",
                    RepositoryRegistry.Builder.repositoryRegistry()
                            .withRepositories(repositories)
                            .build());
        }
    }

    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "action-registry")
    public static class OwnActionRegistry {
        @Produces
        @Singleton
        @SuppressWarnings({"unchecked", "rawtypes"})
        ActionRegistry ownActionRegistry(@All List<Action<?, ?>> actions) {
            return remember("action-registry", (ActionRegistry) ActionRegistry.Builder.actionRegistry()
                    .withActions((List) actions)
                    .build());
        }
    }

    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "action-executor")
    public static class OwnActionExecutor {
        @Produces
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

    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "jobs-connection-provider")
    public static class OwnJobsConnectionProvider {
        @Produces
        @Singleton
        @Named(JOBS)
        ConnectionProvider ownJobsConnectionProvider() {
            return remember(
                    "jobs-connection-provider",
                    ConnectionProvider.hikariConnectionProvider(OwnShardingBeans.theTestDatabase()));
        }

        void close(@Disposes @Named(JOBS) ConnectionProvider provider) {
            provider.close();
        }
    }

    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "unnamed-connection-provider")
    public static class OwnUnnamedConnectionProvider {
        @Produces
        @Singleton
        ConnectionProvider ownConnectionProvider() {
            return remember(
                    "unnamed-connection-provider",
                    ConnectionProvider.hikariConnectionProvider(OwnShardingBeans.theTestDatabase()));
        }

        void close(@Disposes ConnectionProvider provider) {
            provider.close();
        }
    }

    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "job-registry")
    public static class OwnJobRegistry {
        @Produces
        @Singleton
        JobRegistry ownJobRegistry(
                @Named(JOBS) ConnectionProvider jobsConnectionProvider, @All List<DistributedJob> jobs) {
            return remember(
                    "job-registry",
                    JobRegistry.jobRegistry()
                            .connectionProvider(jobsConnectionProvider)
                            .registerShutdownHook(false)
                            .pollInterval(Duration.ofSeconds(1))
                            .withJobs(jobs)
                            .build());
        }
    }

    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "event-handler-registry")
    public static class OwnEventHandlerRegistry {
        @Produces
        @Singleton
        EventHandlerRegistry ownEventHandlerRegistry(@All List<EventHandler<?>> handlers) {
            return remember(
                    "event-handler-registry",
                    EventHandlerRegistry.eventHandlerRegistry()
                            .withHandlers(handlers)
                            .build());
        }
    }

    /** A job of the application's own, of no Ekbatan type: Ekbatan's two event jobs must stay. */
    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "unrelated-job")
    public static class OwnUnrelatedJob {
        @Produces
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
}
