package io.ekbatan.test.local_event_handler.widget.handler;

import io.ekbatan.events.localeventhandler.EventEnvelope;
import io.ekbatan.events.localeventhandler.EventHandler;
import io.ekbatan.test.local_event_handler.widget.models.events.WidgetCreatedEvent;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

/** Slow but healthy: every call sleeps {@code sleep}, then returns normally. */
public final class SleepingWidgetCreatedHandler implements EventHandler<WidgetCreatedEvent> {

    private final String name;
    private final Duration sleep;
    private final Optional<Duration> timeout;
    private final AtomicInteger finished = new AtomicInteger();

    public SleepingWidgetCreatedHandler(String name, Duration sleep, Optional<Duration> timeout) {
        this.name = name;
        this.sleep = sleep;
        this.timeout = timeout;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public Optional<Duration> timeout() {
        return timeout;
    }

    @Override
    public Class<WidgetCreatedEvent> eventType() {
        return WidgetCreatedEvent.class;
    }

    @Override
    public void handle(EventEnvelope<WidgetCreatedEvent> envelope) throws InterruptedException {
        Thread.sleep(sleep);
        finished.incrementAndGet();
    }

    public int finished() {
        return finished.get();
    }
}
