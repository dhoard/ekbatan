package io.ekbatan.distributedjobs.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.ekbatan.core.config.PropertyKeyNormalizer;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.dataformat.javaprop.JavaPropsMapper;

/** {@code ekbatan.jobs.schema}: the schema that holds the jobs table, from code and from configuration. */
class JobsConfigSchemaTest {

    /** The same mapper {@code EkbatanCoreConfiguration.bindSubtree} builds. */
    private static final JavaPropsMapper MAPPER = JavaPropsMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private static final String RULE =
            "schema must be 1 to 63 lowercase letters, digits or underscores, not" + " starting with a digit; got '";

    @Test
    void left_out_there_is_no_schema() {
        assertThat(JobsConfig.defaults().schema).isEmpty();
        assertThat(JobsConfig.jobsConfig().schema(null).build().schema).isEmpty();
    }

    @Test
    void the_builder_sets_it() {
        assertThat(JobsConfig.jobsConfig().schema("orders_jobs").build().schema).contains("orders_jobs");
    }

    @Test
    void configuration_binds_it() {
        var key = PropertyKeyNormalizer.kebabToCamel("schema");

        assertThat(bind(Map.of(key, "orders_jobs")).schema).contains("orders_jobs");
    }

    @ParameterizedTest
    @ValueSource(strings = {"orders_jobs", "_jobs", "a", "j0bs_2"})
    void a_name_within_the_rule_is_kept(String name) {
        assertThat(JobsConfig.jobsConfig().schema(name).build().schema).contains(name);
    }

    @Test
    void sixty_three_characters_is_the_limit() {
        var longest = "a".repeat(63);

        assertThat(JobsConfig.jobsConfig().schema(longest).build().schema).contains(longest);
        assertThatThrownBy(() -> JobsConfig.jobsConfig().schema(longest + "a").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(RULE + longest + "a'");
    }

    @ParameterizedTest
    @ValueSource(strings = {"Orders", "", "1jobs", "orders-jobs", "orders.jobs", "orders jobs", "jobs;"})
    void a_name_that_breaks_the_rule_is_refused(String name) {
        assertThatThrownBy(() -> JobsConfig.jobsConfig().schema(name).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(RULE + name + "'");
    }

    @Test
    void a_configured_name_that_breaks_the_rule_is_refused() {
        assertThatThrownBy(() -> bind(Map.of("schema", "Orders"))).hasRootCauseMessage(RULE + "Orders'");
    }

    private static JobsConfig bind(Map<String, String> properties) {
        var props = new Properties();
        props.putAll(properties);
        try {
            return MAPPER.readPropertiesAs(props, JobsConfig.class);
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
