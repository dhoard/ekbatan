package io.ekbatan.test.di.shared.widget.handler;

import io.ekbatan.di.EkbatanEventHandler;
import io.ekbatan.events.localeventhandler.EventEnvelope;
import io.ekbatan.events.localeventhandler.EventHandler;
import io.ekbatan.test.di.shared.widget.models.events.WidgetCreatedEvent;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Takes {@link #SLOW} for a widget named {@link #SLOW_NAME}, and returns at once for any other.
 *
 * <p>Each DI-flavor integration test app sets, in its configuration file, a handler time limit
 * shorter than {@link #SLOW} and turns the limit off. This handler finishing a slow widget - never
 * interrupted - shows the starter read the switch from the file and honoured it: with the limit
 * on, the job would cut the call off and interrupt it.
 */
@EkbatanEventHandler
public class WidgetCreatedSlowHandler implements EventHandler<WidgetCreatedEvent> {

    public static final String SLOW_NAME = "slow widget";
    public static final Duration SLOW = Duration.ofSeconds(2);

    private final List<String> finishedNames = new CopyOnWriteArrayList<>();
    private final AtomicInteger interrupts = new AtomicInteger();

    @Override
    public String name() {
        return "widget-created-slow-handler";
    }

    @Override
    public Class<WidgetCreatedEvent> eventType() {
        return WidgetCreatedEvent.class;
    }

    @Override
    public void handle(EventEnvelope<WidgetCreatedEvent> envelope) throws InterruptedException {
        if (SLOW_NAME.equals(envelope.event.name)) {
            try {
                Thread.sleep(SLOW);
            } catch (InterruptedException e) {
                interrupts.incrementAndGet();
                throw e;
            }
        }
        finishedNames.add(envelope.event.name);
    }

    /** The names of the widgets whose call ran to the end. */
    public List<String> finishedNames() {
        return List.copyOf(finishedNames);
    }

    /** How many calls the job interrupted. */
    public int interrupts() {
        return interrupts.get();
    }
}
