package io.ekbatan.test.di;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import org.junit.jupiter.api.Test;

/** The application's own {@code EventHandlerRegistry} bean replaces the extension's: see {@link OwnBeanTestBase}. */
@QuarkusTest
@TestProfile(OwnEventHandlerRegistryTest.Profile.class)
@QuarkusTestResource(value = PostgresTestResource.class, restrictToAnnotatedClass = true)
class OwnEventHandlerRegistryTest extends OwnBeanTestBase {

    public static class Profile extends OwnBeanProfile {
        public Profile() {
            super("event-handler-registry");
        }
    }

    @Test
    void the_apps_own_bean_is_the_one_used() throws Exception {
        checkEventHandlerRegistry();
    }
}
