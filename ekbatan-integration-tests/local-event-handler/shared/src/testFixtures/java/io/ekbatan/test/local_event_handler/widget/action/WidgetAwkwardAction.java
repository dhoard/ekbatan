package io.ekbatan.test.local_event_handler.widget.action;

import io.ekbatan.core.action.Action;
import io.ekbatan.core.repository.AbstractRepository;
import io.ekbatan.test.local_event_handler.widget.models.Widget;
import io.ekbatan.test.local_event_handler.widget.models.events.WidgetAwkwardEvent;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.security.Principal;
import java.time.Clock;
import java.util.UUID;

/** Puts the awkward event on a widget, with awkward numbers in its params too. */
public final class WidgetAwkwardAction extends Action<WidgetAwkwardAction.Params, Widget> {

    /** Params with numbers a double cannot hold, so the action_params column is checked as well. */
    public record Params(
            UUID widgetId,
            BigDecimal trailingZero,
            BigDecimal eighteenDecimals,
            BigDecimal sixtyDigits,
            BigDecimal tiny,
            BigInteger hugeWhole,
            String text) {

        /** The awkward params for this widget. */
        public static Params of(UUID widgetId) {
            return new Params(
                    widgetId,
                    new BigDecimal("120.50"),
                    new BigDecimal("0.123456789012345678"),
                    new BigDecimal("123456789012345678901234567890.123456789012345678901234567890"),
                    new BigDecimal("0.0000001"),
                    BigInteger.TWO.pow(70),
                    WidgetAwkwardEvent.TEXT);
        }
    }

    private final AbstractRepository<Widget, ?, ?, UUID> widgets;

    public WidgetAwkwardAction(Clock clock, AbstractRepository<Widget, ?, ?, UUID> widgets) {
        super(clock);
        this.widgets = widgets;
    }

    @Override
    protected Widget perform(Principal principal, Params params) {
        final var widget = widgets.findById(params.widgetId()).orElseThrow();
        return plan().update(widget.copy()
                .withEvent(new WidgetAwkwardEvent(params.widgetId().toString()))
                .build());
    }
}
