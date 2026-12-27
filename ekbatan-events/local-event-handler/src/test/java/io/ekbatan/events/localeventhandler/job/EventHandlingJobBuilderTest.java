package io.ekbatan.events.localeventhandler.job;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The handler time limit's checks, made when the job is built. They come before the job's
 * collaborators are checked, so no database is needed to reach them.
 */
class EventHandlingJobBuilderTest {

    private static final String NOT_MORE_THAN_ZERO = "handlerTimeout must be more than zero (left out, it is 1 minute);"
            + " to turn the limit off, set handlerTimeoutEnabled to false";

    @ParameterizedTest
    @ValueSource(strings = {"PT0S", "PT-1S", "-PT0.001S"})
    void a_handler_timeout_of_zero_or_less_is_refused_saying_how_to_turn_the_limit_off(String written) {
        var builder = EventHandlingJob.eventHandlingJob().handlerTimeout(Duration.parse(written));

        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(NOT_MORE_THAN_ZERO);
    }

    @Test
    void zero_is_refused_even_with_the_limit_turned_off() {
        var builder =
                EventHandlingJob.eventHandlingJob().handlerTimeoutEnabled(false).handlerTimeout(Duration.ZERO);

        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(NOT_MORE_THAN_ZERO);
    }

    @Test
    void a_null_handler_timeout_is_refused() {
        var builder = EventHandlingJob.eventHandlingJob().handlerTimeout(null);

        assertThatThrownBy(builder::build).hasMessage("handlerTimeout is required");
    }

    @Test
    void a_valid_limit_passes_its_check_and_reaches_the_next_one() {
        // the next check after the limit is the database registry's
        var builder = EventHandlingJob.eventHandlingJob().handlerTimeout(Duration.ofDays(30));

        assertThatThrownBy(builder::build).hasMessage("databaseRegistry is required");
    }
}
