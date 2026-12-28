package io.ekbatan.test.local_event_handler.widget.handler;

import io.ekbatan.events.localeventhandler.EventEnvelope;
import io.ekbatan.events.localeventhandler.EventHandler;
import io.ekbatan.test.local_event_handler.widget.models.events.WidgetAwkwardEvent;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** Keeps every envelope it is given, so a test can see exactly what a handler receives. */
public final class WidgetAwkwardHandler implements EventHandler<WidgetAwkwardEvent> {

    private final List<EventEnvelope<WidgetAwkwardEvent>> received = new CopyOnWriteArrayList<>();

    @Override
    public String name() {
        return "widget-awkward-handler";
    }

    @Override
    public Class<WidgetAwkwardEvent> eventType() {
        return WidgetAwkwardEvent.class;
    }

    @Override
    public void handle(EventEnvelope<WidgetAwkwardEvent> envelope) {
        received.add(envelope);
    }

    public List<EventEnvelope<WidgetAwkwardEvent>> received() {
        return List.copyOf(received);
    }
}
