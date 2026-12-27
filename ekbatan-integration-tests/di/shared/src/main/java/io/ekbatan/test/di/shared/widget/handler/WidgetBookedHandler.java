package io.ekbatan.test.di.shared.widget.handler;

import io.ekbatan.di.EkbatanEventHandler;
import io.ekbatan.events.localeventhandler.EventEnvelope;
import io.ekbatan.events.localeventhandler.EventHandler;
import io.ekbatan.test.di.shared.widget.models.events.WidgetBookedEvent;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** Keeps the pickup time each booking's handler call was given, by widget name. */
@EkbatanEventHandler
public class WidgetBookedHandler implements EventHandler<WidgetBookedEvent> {

    private final Map<String, OffsetDateTime> pickupAtByName = new ConcurrentHashMap<>();

    @Override
    public String name() {
        return "widget-booked-handler";
    }

    @Override
    public Class<WidgetBookedEvent> eventType() {
        return WidgetBookedEvent.class;
    }

    @Override
    public void handle(EventEnvelope<WidgetBookedEvent> envelope) {
        pickupAtByName.put(envelope.event.name, envelope.event.pickupAt);
    }

    public Optional<OffsetDateTime> pickupAt(String name) {
        return Optional.ofNullable(pickupAtByName.get(name));
    }
}
