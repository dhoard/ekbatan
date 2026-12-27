package io.ekbatan.micronaut;

import io.micronaut.context.annotation.Replaces;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.event.ShutdownEvent;
import io.micronaut.context.event.StartupEvent;
import jakarta.inject.Singleton;

/**
 * Takes the jobs' start-up listener's place in the tests that start a real bean container without
 * a database: starting the jobs needs one. Only present when a test sets {@value #SWITCH}.
 */
@Singleton
@Requires(property = NoJobsAtStartup.SWITCH)
@Replaces(EkbatanDistributedJobsConfiguration.Lifecycle.class)
class NoJobsAtStartup extends EkbatanDistributedJobsConfiguration.Lifecycle {

    static final String SWITCH = "ekbatan-test.no-jobs-at-startup";

    NoJobsAtStartup() {
        super(null);
    }

    @Override
    public void onApplicationEvent(StartupEvent event) {}

    @Override
    public void onShutdown(ShutdownEvent event) {}
}
