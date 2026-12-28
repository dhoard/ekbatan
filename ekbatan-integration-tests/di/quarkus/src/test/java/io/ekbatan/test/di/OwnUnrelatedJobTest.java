package io.ekbatan.test.di;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import org.junit.jupiter.api.Test;

/** The application's own job of no Ekbatan type leaves the extension's two event jobs in place: see {@link OwnBeanTestBase}. */
@QuarkusTest
@TestProfile(OwnUnrelatedJobTest.Profile.class)
@QuarkusTestResource(value = PostgresTestResource.class, restrictToAnnotatedClass = true)
class OwnUnrelatedJobTest extends OwnBeanTestBase {

    public static class Profile extends OwnBeanProfile {
        public Profile() {
            super("unrelated-job");
        }
    }

    @Test
    void the_apps_own_bean_is_the_one_used() throws Exception {
        checkUnrelatedJob();
    }
}
