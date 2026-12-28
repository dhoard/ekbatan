package io.ekbatan.test.di;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.ekbatan.core.action.ActionExecutor;
import io.ekbatan.core.action.ActionRegistry;
import io.ekbatan.core.persistence.ConnectionProvider;
import io.ekbatan.core.repository.RepositoryRegistry;
import io.ekbatan.distributedjobs.DistributedJob;
import io.ekbatan.distributedjobs.JobRegistry;
import io.ekbatan.distributedjobs.config.JobsConfig;
import io.ekbatan.events.localeventhandler.EventHandlerRegistry;
import io.ekbatan.events.localeventhandler.config.LocalEventHandlerConfig;
import io.ekbatan.events.localeventhandler.job.EventFanoutJob;
import io.ekbatan.events.localeventhandler.job.EventHandlingJob;
import io.ekbatan.test.di.shared.widget.action.WidgetBookAction;
import io.ekbatan.test.di.shared.widget.action.WidgetCreateAction;
import io.ekbatan.test.di.shared.widget.handler.WidgetBookedHandler;
import io.ekbatan.test.di.shared.widget.handler.WidgetCreatedCounterHandler;
import io.ekbatan.test.di.shared.widget.models.Widget;
import io.quarkus.arc.All;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import java.lang.reflect.Field;
import java.time.Clock;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import tools.jackson.databind.json.JsonMapper;

/**
 * What the own-bean tests check: the application's own bean is the one handed out, and the one the
 * extension's other beans were built with (read from their fields), and the application still
 * works with it (an action runs; where the bean is on the event path, a handler receives the event).
 */
abstract class OwnBeanTestBase {

    @Inject
    ActionExecutor executor;

    @Inject
    Clock clock;

    @Inject
    JsonMapper jsonMapper;

    @Inject
    JobsConfig jobsConfig;

    @Inject
    LocalEventHandlerConfig localEventHandlerConfig;

    @Inject
    RepositoryRegistry repositoryRegistry;

    @Inject
    ActionRegistry actionRegistry;

    @Inject
    JobRegistry jobRegistry;

    @Inject
    EventHandlerRegistry eventHandlerRegistry;

    @Inject
    EventFanoutJob fanoutJob;

    @Inject
    EventHandlingJob handlingJob;

    @Inject
    @Named(OwnBeans.JOBS)
    ConnectionProvider jobsConnectionProvider;

    @Inject
    Instance<ConnectionProvider> connectionProviders;

    @Inject
    @All
    List<DistributedJob> jobs;

    @Inject
    WidgetCreatedCounterHandler counterHandler;

    @Inject
    WidgetBookedHandler bookedHandler;

    static Object made(String ownBean) {
        var bean = OwnBeans.MADE.get(ownBean);
        assertThat(bean).as("the own bean " + ownBean + " was made").isNotNull();
        return bean;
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

    Widget createWidget(String name) throws Exception {
        return executor.execute(
                () -> "test-user", WidgetCreateAction.class, new WidgetCreateAction.Params(name, "red"));
    }

    void aHandlerReceives(String name) throws Exception {
        createWidget(name);
        await().atMost(Duration.ofSeconds(20))
                .pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> assertThat(counterHandler.handledNames()).contains(name));
    }

    @SuppressWarnings("unchecked")
    List<String> jobNames() {
        return (List<String>) field(jobRegistry, "jobNames");
    }

    // One check per own bean

    void checkClock() throws Exception {
        var own = made("clock");
        assertThat(clock).isSameAs(own);
        assertThat(field(executor, "clock")).isSameAs(own);
        assertThat(field(fanoutJob, "clock")).isSameAs(own);
        assertThat(field(handlingJob, "clock")).isSameAs(own);
        assertThat(createWidget("own-clock").createdDate).isEqualTo(OwnBeans.FIXED_TIME);
    }

    void checkJsonMapper() throws Exception {
        var own = made("json-mapper");
        assertThat(jsonMapper).isSameAs(own);
        assertThat(field(executor.eventPersister, "objectMapper")).isSameAs(own);
        assertThat(field(handlingJob, "objectMapper")).isSameAs(own);
        // The own mapper keeps an offset; the extension's moves it to UTC
        var pickupAt = OffsetDateTime.parse("2026-03-14T14:00:00+03:30");
        executor.execute(
                () -> "test-user", WidgetBookAction.class, new WidgetBookAction.Params("own-mapper", pickupAt));
        await().atMost(Duration.ofSeconds(20))
                .pollInterval(Duration.ofMillis(200))
                .until(() -> bookedHandler.pickupAt("own-mapper").isPresent());
        assertThat(bookedHandler.pickupAt("own-mapper")).contains(pickupAt);
    }

    void checkJobsConfig() {
        assertThat(jobsConfig).isSameAs(made("jobs-config"));
        assertThat(field(field(jobRegistry, "scheduler"), "shutdownMaxWait")).isEqualTo(Duration.ofSeconds(7));
        // application.properties sets ekbatan.jobs.schema=di_jobs; the own bean names no schema and wins
        assertThat(field(jobRegistry, "tableName")).isEqualTo("scheduled_tasks");
    }

    void checkLocalEventHandlerConfig() throws Exception {
        assertThat(localEventHandlerConfig).isSameAs(made("local-event-handler-config"));
        assertThat(field(fanoutJob, "pollDelay")).isEqualTo(Duration.ofMillis(700));
        assertThat(field(handlingJob, "pollDelay")).isEqualTo(Duration.ofMillis(800));
        aHandlerReceives("own-local-event-handler-config");
    }

    void checkRepositoryRegistry() throws Exception {
        var own = made("repository-registry");
        assertThat(repositoryRegistry).isSameAs(own);
        assertThat(field(executor, "repositoryRegistry")).isSameAs(own);
        createWidget("own-repository-registry");
    }

    void checkActionRegistry() throws Exception {
        var own = made("action-registry");
        assertThat(actionRegistry).isSameAs(own);
        assertThat(field(executor, "actionRegistry")).isSameAs(own);
        createWidget("own-action-registry");
    }

    void checkActionExecutor() throws Exception {
        assertThat(executor).isSameAs(made("action-executor"));
        assertThat(field(executor, "namespace")).isEqualTo("own.executor");
        aHandlerReceives("own-action-executor");
    }

    void checkJobsConnectionProvider() throws Exception {
        assertThat(jobsConnectionProvider).isSameAs(made("jobs-connection-provider"));
        aHandlerReceives("own-jobs-connection-provider");
    }

    void checkUnnamedConnectionProvider() {
        var unnamed = connectionProviders.get();
        var own = made("unnamed-connection-provider");
        assertThat(unnamed).isSameAs(own);
        assertThat(jobsConnectionProvider).isNotSameAs(own);
    }

    void checkJobRegistry() throws Exception {
        assertThat(jobRegistry).isSameAs(made("job-registry"));
        // The extension starts it at startup, so the jobs run
        aHandlerReceives("own-job-registry");
    }

    void checkEventHandlerRegistry() throws Exception {
        var own = made("event-handler-registry");
        assertThat(eventHandlerRegistry).isSameAs(own);
        assertThat(field(fanoutJob, "eventHandlerRegistry")).isSameAs(own);
        assertThat(field(handlingJob, "eventHandlerRegistry")).isSameAs(own);
        aHandlerReceives("own-event-handler-registry");
    }

    void checkUnrelatedJob() throws Exception {
        var own = (DistributedJob) made("unrelated-job");
        assertThat(jobs).contains(own);
        assertThat(jobNames()).contains(own.name(), fanoutJob.name(), handlingJob.name());
        aHandlerReceives("own-unrelated-job");
    }
}
