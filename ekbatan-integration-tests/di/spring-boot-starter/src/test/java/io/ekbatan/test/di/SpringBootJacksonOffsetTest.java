package io.ekbatan.test.di;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.OffsetDateTime;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import tools.jackson.databind.json.JsonMapper;

/**
 * The Spring Boot key the docs name for keeping a time's offset: Spring Boot's JSON mapper moves a
 * time with an offset to UTC unless {@code spring.jackson.datatype.datetime.adjust-dates-to-context-time-zone}
 * is {@code false}. Ekbatan's event handler reads events with that same mapper.
 */
class SpringBootJacksonOffsetTest {

    private static final String WRITTEN = "\"2026-03-14T14:00:00+03:30\"";

    private final ApplicationContextRunner runner =
            new ApplicationContextRunner().withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class));

    @Test
    void spring_boots_mapper_moves_an_offset_to_utc_by_default() {
        runner.run(context -> assertThat(context.getBean(JsonMapper.class).readValue(WRITTEN, OffsetDateTime.class))
                .isEqualTo(OffsetDateTime.parse("2026-03-14T10:30:00Z")));
    }

    @Test
    void the_key_keeps_the_offset() {
        runner.withPropertyValues("spring.jackson.datatype.datetime.adjust-dates-to-context-time-zone=false")
                .run(context -> assertThat(context.getBean(JsonMapper.class).readValue(WRITTEN, OffsetDateTime.class))
                        .isEqualTo(OffsetDateTime.parse("2026-03-14T14:00:00+03:30")));
    }
}
