package io.ekbatan.test.di.shared.widget.action;

import static io.ekbatan.test.di.shared.widget.models.WidgetState.ACTIVE;

import io.ekbatan.core.action.Action;
import io.ekbatan.core.domain.Id;
import io.ekbatan.di.EkbatanAction;
import io.ekbatan.test.di.shared.widget.models.Widget;
import io.ekbatan.test.di.shared.widget.models.WidgetBuilder;
import io.ekbatan.test.di.shared.widget.models.events.WidgetBookedEvent;
import java.security.Principal;
import java.time.Clock;
import java.time.OffsetDateTime;

/** Adds a widget booked for a time with an offset; it raises only {@link WidgetBookedEvent}. */
@EkbatanAction
public class WidgetBookAction extends Action<WidgetBookAction.Params, Widget> {

    public record Params(String name, OffsetDateTime pickupAt) {}

    public WidgetBookAction(Clock clock) {
        super(clock);
    }

    @Override
    protected Widget perform(Principal principal, Params params) {
        final var id = Id.random(Widget.class);
        return plan().add(WidgetBuilder.widget()
                .id(id)
                .state(ACTIVE)
                .name(params.name())
                .color("booked")
                .createdDate(clock.instant())
                .withInitialVersion()
                .withEvent(new WidgetBookedEvent(id, params.name(), params.pickupAt()))
                .build());
    }
}
