package io.ekbatan.test.local_event_handler.widget.handler;

import io.ekbatan.events.localeventhandler.EventEnvelope;
import io.ekbatan.events.localeventhandler.EventHandler;
import io.ekbatan.test.local_event_handler.widget.models.events.WidgetCreatedEvent;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Never returns on its own: every call waits until the test calls {@link #release()}, as a handler
 * stuck on an external call with no timeout would. By default an interrupt ends the wait, as it
 * ends a blocked socket read on a virtual thread; with {@code ignoreInterrupts} the call keeps
 * waiting through any interrupt, as code that swallows one would.
 */
public final class StuckWidgetCreatedHandler implements EventHandler<WidgetCreatedEvent> {

    private final String name;
    private final Optional<Duration> timeout;
    private final boolean ignoreInterrupts;
    private final CountDownLatch release = new CountDownLatch(1);
    private final AtomicInteger calls = new AtomicInteger();
    private final AtomicInteger interrupts = new AtomicInteger();
    private final AtomicInteger running = new AtomicInteger();

    public StuckWidgetCreatedHandler(String name) {
        this(name, Optional.empty(), false);
    }

    public StuckWidgetCreatedHandler(String name, Optional<Duration> timeout, boolean ignoreInterrupts) {
        this.name = name;
        this.timeout = timeout;
        this.ignoreInterrupts = ignoreInterrupts;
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
        calls.incrementAndGet();
        running.incrementAndGet();
        try {
            waitForRelease();
        } finally {
            running.decrementAndGet();
        }
    }

    private void waitForRelease() throws InterruptedException {
        if (!ignoreInterrupts) {
            try {
                release.await();
            } catch (InterruptedException e) {
                interrupts.incrementAndGet();
                throw e;
            }
            return;
        }
        var interrupted = false;
        while (true) {
            try {
                release.await();
                break;
            } catch (InterruptedException e) {
                interrupts.incrementAndGet();
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** Lets every waiting and future call return. */
    public void release() {
        release.countDown();
    }

    public int calls() {
        return calls.get();
    }

    /** How many calls are waiting right now. */
    public int running() {
        return running.get();
    }

    /** How many times a call saw the job's interrupt. */
    public int interrupts() {
        return interrupts.get();
    }
}
