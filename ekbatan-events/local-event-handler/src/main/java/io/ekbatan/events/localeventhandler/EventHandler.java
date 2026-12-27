package io.ekbatan.events.localeventhandler;

import io.ekbatan.core.domain.ModelEvent;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;

/**
 * The contract a user implements to react to a specific {@link ModelEvent} subtype.
 *
 * <p>An application registers one or more {@code EventHandler}s with an
 * {@link EventHandlerRegistry}, then wires the registry into both {@code EventFanoutJob}
 * (which uses it to learn subscriptions) and {@code EventHandlingJob} (which uses it to
 * route deliveries to the named handler).
 *
 * <p>Multiple handlers may subscribe to the same event type. Each gets its own
 * {@code event_notifications} row and its own retry/expiry lifecycle.
 *
 * @param <E> the {@link ModelEvent} subtype this handler subscribes to
 */
public interface EventHandler<E extends ModelEvent<?>> {

    /**
     * Cluster-stable identifier for this handler. Stored in
     * {@code event_notifications.handler_name} when new notification rows are created.
     * Keep this stable across class/package renames unless you intentionally want a new
     * subscription identity.
     *
     * @return the handler's stable name.
     */
    String name();

    /**
     * Former cluster-stable identifiers that should still resolve to this handler when
     * existing {@code event_notifications} rows are drained. Aliases are lookup-only:
     * {@code EventFanoutJob} writes new notification rows with {@link #name()}, never
     * with an alias.
     *
     * <p>Use aliases for safe handler renames. Leave them in place until every queued row
     * under the old name has reached a terminal state, or longer if old rows may be restored
     * from backups.
     *
     * @return former handler names that should route to this handler.
     */
    default Set<String> aliases() {
        return Set.of();
    }

    /**
     * How long one call of {@link #handle} may run before the handling job stops waiting for it.
     * Empty, the default, means the job's own limit: {@code handlerTimeout}, 1 minute unless set.
     * Return a value to give this handler a shorter or a longer limit. Zero or less is refused when
     * the handler is registered. When the job's limit is turned off
     * ({@code handlerTimeoutEnabled(false)}), no call is limited, this handler's included.
     *
     * <p>When a call runs past its limit, the job interrupts it and records the notification as
     * failed, exactly as if {@link #handle} had thrown: it is retried with the usual backoff, or
     * expires at the end of the retention window. A call that ignores the interrupt keeps running
     * in the background and may still be running when the retry starts, so the handler must stay
     * idempotent - and every external call it makes should have its own timeout.
     *
     * @return this handler's own time limit, or empty to use the job's.
     */
    default Optional<Duration> timeout() {
        return Optional.empty();
    }

    /** {@return the {@link ModelEvent} subtype this handler subscribes to} */
    Class<E> eventType();

    /**
     * Handle one delivery. The {@link EventEnvelope} carries the typed event payload plus
     * the surrounding action context (namespace, action id/name/params, timestamps,
     * model id/type, event date, event id). Throwing causes the dispatch job to record a
     * failure and schedule a retry, subject to the {@code maxBackoffCap} backoff and the
     * {@code retentionWindow} cap (after which the row is transitioned to {@code EXPIRED}
     * and never invoked again). Running past the time limit (see {@link #timeout()}) is
     * recorded the same way.
     *
     * @param envelope the delivery's typed payload plus its surrounding action context.
     * @throws Exception any exception is treated as a failed delivery and triggers a retry.
     */
    void handle(EventEnvelope<E> envelope) throws Exception;
}
