package io.ekbatan.test.di;

import io.ekbatan.core.action.ActionExecutor;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * An application's own {@code DatabaseRegistry} bean takes the place of the extension's, and with it the
 * {@code ekbatan.sharding.eventlog-schema} key: the key names {@code orders_eventlog}, the own
 * bean {@code own_eventlog}, and the events land in {@code own_eventlog}.
 */
@QuarkusTest
@TestProfile(OwnDatabaseRegistryBeanTest.Profile.class)
@QuarkusTestResource(value = PostgresWithOwnEventlogTestResource.class, restrictToAnnotatedClass = true)
class OwnDatabaseRegistryBeanTest {

    public static class Profile implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of(OwnShardingBeans.SWITCH, "registry", "ekbatan.sharding.eventlog-schema", "orders_eventlog");
        }
    }

    @Inject
    DatabaseRegistry databaseRegistry;

    @Inject
    ActionExecutor executor;

    @Test
    void the_apps_own_bean_wins_over_the_key() throws Exception {
        OwnShardingBeanTestSupport.eventsGoToOwnEventlog(databaseRegistry, executor, "own-registry-widget");
    }
}
