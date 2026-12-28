package io.ekbatan.test.local_event_handler.widget.action;

import io.ekbatan.core.action.Action;
import io.ekbatan.core.repository.AbstractRepository;
import io.ekbatan.test.local_event_handler.widget.models.Widget;
import io.ekbatan.test.local_event_handler.widget.models.events.WidgetBookedEvent;
import java.security.Principal;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.util.UUID;

/** Books a widget for a time with an offset, raising {@link WidgetBookedEvent}. */
public final class WidgetBookAction extends Action<WidgetBookAction.Params, Widget> {

    public record Params(UUID widgetId, OffsetDateTime pickupAt) {}

    private final AbstractRepository<Widget, ?, ?, UUID> widgets;

    public WidgetBookAction(Clock clock, AbstractRepository<Widget, ?, ?, UUID> widgets) {
        super(clock);
        this.widgets = widgets;
    }

    @Override
    protected Widget perform(Principal principal, Params params) {
        final var widget = widgets.findById(params.widgetId()).orElseThrow();
        return plan().update(widget.copy()
                .withEvent(new WidgetBookedEvent(params.widgetId().toString(), params.pickupAt()))
                .build());
    }
}
