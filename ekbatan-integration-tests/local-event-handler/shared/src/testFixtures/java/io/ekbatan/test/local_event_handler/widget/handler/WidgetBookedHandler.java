package io.ekbatan.test.local_event_handler.widget.handler;

import io.ekbatan.events.localeventhandler.EventEnvelope;
import io.ekbatan.events.localeventhandler.EventHandler;
import io.ekbatan.test.local_event_handler.widget.models.events.WidgetBookedEvent;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** Keeps every booking event it is given, so a test can see the time a handler receives. */
public final class WidgetBookedHandler implements EventHandler<WidgetBookedEvent> {

    private final List<WidgetBookedEvent> received = new CopyOnWriteArrayList<>();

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
        received.add(envelope.event);
    }

    public List<WidgetBookedEvent> received() {
        return List.copyOf(received);
    }
}
