package io.ekbatan.events.localeventhandler.job;

import static io.ekbatan.events.localeventhandler.EventEnvelope.Builder.eventEnvelope;

import com.github.kagkarlsson.scheduler.task.ExecutionContext;
import com.github.kagkarlsson.scheduler.task.schedule.FixedDelay;
import com.github.kagkarlsson.scheduler.task.schedule.Schedule;
import io.ekbatan.core.internal.Validate;
import io.ekbatan.core.persistence.TransactionManager;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.distributedjobs.DistributedJob;
import io.ekbatan.events.localeventhandler.EventEnvelope;
import io.ekbatan.events.localeventhandler.EventHandler;
import io.ekbatan.events.localeventhandler.EventHandlerRegistry;
import io.ekbatan.events.localeventhandler.model.EventNotification;
import io.ekbatan.events.localeventhandler.repository.EventNotificationRepository;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.ObjectMapper;

/**
 * {@link DistributedJob} that drains every shard's due {@code event_notifications}. Each
 * notification row carries a denormalized copy of the event and action context (snapshotted
 * by the fan-out job at write time), so dispatch reads everything it needs from the single
 * row - no JOIN, no second query.
 *
 * <p>Behavior per claimed row:
 * <ol>
 *   <li><b>Pre-flight cap check</b>: if {@code now > event_date + retentionWindow} (default
 *       7 days), the row is transitioned to EXPIRED without invoking the handler.</li>
 *   <li><b>Resolve handler</b> via {@link EventHandlerRegistry#handlerFor(String)}. If no
 *       handler is currently registered for the row's name (e.g. it was removed in a recent
 *       deploy), the row is treated as a delivery failure and retried until the cap.</li>
 *   <li><b>Deserialize</b> the row's {@code payload} into the handler's
 *       {@link EventHandler#eventType()} via the configured {@link ObjectMapper}.</li>
 *   <li><b>Invoke</b> the handler. Success -> SUCCEEDED. Throw, or run past the time limit ->
 *       bump attempts, schedule next retry via {@link Backoff} capped at {@code maxBackoffCap},
 *       or EXPIRED if the proposed retry would land past the deadline.</li>
 * </ol>
 *
 * <p>Within a single batch: pre-flight expiry rows are bucketed up-front; the remaining
 * rows have their handlers invoked in parallel on virtual threads. Each call may run for the
 * handler's own {@link EventHandler#timeout()}, else {@link Builder#handlerTimeout} (1 minute),
 * counted from the moment it starts. The job waits for each call only that long: one that runs
 * past it is interrupted, logged at WARN, recorded as a failure like a throw, and left to end
 * on its own in the background, so one stuck handler cannot hold back the rest of its batch,
 * the other shards or later rounds. With {@link Builder#handlerTimeoutEnabled} off the job
 * waits for every call however long it takes. Once every call has returned or run out of
 * time, the outcomes are bucketed (succeeded, retry, post-failure expired) and each
 * non-empty bucket is committed in a single batch UPDATE. Worst case: one UPDATE per bucket
 * plus one UPDATE per distinct {@code attempts} value among retries. Crash mid-batch is
 * safe under idempotent handlers - uncommitted rows are picked up on the next round.
 *
 * <p>Across shards: each {@code execute()} runs a continuous round-by-round loop where one
 * round drains a single batch from every shard in parallel on virtual threads, waits for
 * all shards to finish, then either starts another round (if any shard had work) or sleeps
 * for {@link Builder#pollDelay} before checking again. Only shutdown causes
 * {@code execute()} to return.
 */
public final class EventHandlingJob extends DistributedJob {

    private static final Logger LOG = LoggerFactory.getLogger(EventHandlingJob.class);
    private static final Meter METER = GlobalOpenTelemetry.get().getMeter("io.ekbatan.events.localeventhandler");
    private static final LongCounter HANDLED = METER.counterBuilder("ekbatan.events.handled")
            .setDescription("Notification rows processed by the event-handling job, tagged by outcome")
            .setUnit("{notification}")
            .build();
    /**
     * Wall-clock duration of a single handler invocation, tagged by handler and by whether that
     * invocation succeeded. Answers "which handler is slow", which no counter can - a handler that
     * degrades from 5ms to 5s shows up here long before it starts failing.
     */
    private static final DoubleHistogram HANDLER_DURATION = METER.histogramBuilder("ekbatan.events.handler.duration")
            .setDescription("Wall-clock duration of a single event-handler invocation")
            .setUnit("s")
            .build();

    /**
     * End-to-end delivery lag: how old the source event was when its handler finally succeeded,
     * tagged by handler. Recorded on success only, so it measures time-to-delivery rather than
     * time-spent-failing. This is the signal that reveals a growing backlog - counters cannot,
     * because a shard falling behind still reports a healthy success count.
     */
    private static final DoubleHistogram DELIVERY_LAG = METER.histogramBuilder("ekbatan.events.delivery.lag")
            .setDescription("Age of the source event when its handler succeeded")
            .setUnit("s")
            .build();

    private static final AttributeKey<String> HANDLER_KEY = AttributeKey.stringKey("handler");
    private static final AttributeKey<String> OUTCOME_KEY = AttributeKey.stringKey("outcome");
    private static final String OUTCOME_SUCCEEDED = "succeeded";
    private static final String OUTCOME_FAILED_RETRY = "failed_retry";
    private static final String OUTCOME_EXPIRED_PREFLIGHT = "expired_preflight";
    private static final String OUTCOME_EXPIRED_POSTFAILURE = "expired_postfailure";

    /**
     * {@link #HANDLER_DURATION} reports an {@code outcome} of {@code succeeded} / {@code failed} /
     * {@code timed_out}, deliberately narrower than the four values above: at the moment a call
     * ends, the only facts known are whether it threw or ran out of time. Whether a failure
     * becomes a retry or an expiry is decided later, against the post-invocation clock, and a
     * pre-flight expiry never invokes a handler at all - so it can never appear in the duration
     * histogram.
     */
    private static final String OUTCOME_FAILED = "failed";

    /**
     * A call the job stopped waiting for because it ran past its time limit. Recorded with the
     * time the job waited, at the moment it gave up; the call's own end, if it ever comes, is
     * not recorded at all.
     */
    private static final String OUTCOME_TIMED_OUT = "timed_out";

    private static final double NANOS_PER_SECOND = 1_000_000_000.0;

    private static final String DEFAULT_NAME = "ekbatan-event-handling";
    private static final Duration DEFAULT_POLL_DELAY = Duration.ofSeconds(1);
    private static final int DEFAULT_BATCH_SIZE = 100;
    private static final Duration DEFAULT_MAX_BACKOFF_CAP = Duration.ofMinutes(5);
    private static final Duration DEFAULT_RETENTION_WINDOW = Duration.ofDays(7);
    private static final Duration DEFAULT_HANDLER_TIMEOUT = Duration.ofMinutes(1);

    private final String name;
    private final Duration pollDelay;
    private final int batchSize;
    private final Duration maxBackoffCap;
    private final Duration retentionWindow;
    private final Duration handlerTimeout;
    private final boolean handlerTimeoutEnabled;
    private final DatabaseRegistry databaseRegistry;
    private final EventHandlerRegistry eventHandlerRegistry;
    private final ObjectMapper objectMapper;
    private final EventNotificationRepository eventNotificationRepository;
    private final Clock clock;

    private EventHandlingJob(Builder builder) {
        this.name = Validate.notNull(builder.name, "name is required");
        this.pollDelay = Validate.notNull(builder.pollDelay, "pollDelay is required");
        Validate.isTrue(!this.pollDelay.isNegative() && !this.pollDelay.isZero(), "pollDelay must be positive");
        this.batchSize = builder.batchSize;
        Validate.isTrue(this.batchSize > 0, "batchSize must be positive");
        this.maxBackoffCap = Validate.notNull(builder.maxBackoffCap, "maxBackoffCap is required");
        Validate.isTrue(
                !this.maxBackoffCap.isNegative() && !this.maxBackoffCap.isZero(), "maxBackoffCap must be positive");
        this.retentionWindow = Validate.notNull(builder.retentionWindow, "retentionWindow is required");
        Validate.isTrue(
                !this.retentionWindow.isNegative() && !this.retentionWindow.isZero(),
                "retentionWindow must be positive");
        this.handlerTimeout = Validate.notNull(builder.handlerTimeout, "handlerTimeout is required");
        Validate.isTrue(
                !this.handlerTimeout.isNegative() && !this.handlerTimeout.isZero(),
                "handlerTimeout must be more than zero (left out, it is 1 minute); to turn the limit off,"
                        + " set handlerTimeoutEnabled to false");
        this.handlerTimeoutEnabled = builder.handlerTimeoutEnabled;
        this.databaseRegistry = Validate.notNull(builder.databaseRegistry, "databaseRegistry is required");
        this.eventHandlerRegistry = Validate.notNull(builder.eventHandlerRegistry, "eventHandlerRegistry is required");
        this.objectMapper = Validate.notNull(builder.objectMapper, "objectMapper is required");
        this.clock = Validate.notNull(builder.clock, "clock is required");
        this.eventNotificationRepository = new EventNotificationRepository(this.databaseRegistry);
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public Schedule schedule() {
        return FixedDelay.of(pollDelay);
    }

    @Override
    public void execute(ExecutionContext ctx) {
        try {
            while (!shouldStop(ctx)) {
                final boolean anyProcessed = drainOneRound();
                if (!anyProcessed && !shouldStop(ctx)) {
                    Thread.sleep(pollDelay.toMillis());
                }
            }
        } catch (InterruptedException e) {
            // db-scheduler's stop interrupts the job when it runs out of patience, and returning
            // is how the job obeys. The flag is deliberately not put back: db-scheduler records
            // the run's end on this same thread right after we return, and a leftover flag makes
            // the virtual thread's socket close under that write. db-scheduler then logs the end
            // as not recorded, and the job's scheduled_tasks row can stay picked until it is
            // declared dead.
        }
        // RuntimeException propagates: db-scheduler re-invokes execute() after FixedDelay
        // (which equals our pollDelay). Per-handler exceptions are already absorbed in
        // classify() and turned into FAILED-state transitions, so this only fires on
        // genuinely unexpected per-round failures (DB connectivity etc.).
    }

    /**
     * One round: launch one virtual-thread fork per shard, each draining a single batch.
     * Wait for all forks.
     *
     * @return {@code true} if any shard processed at least one notification in this round.
     * @throws InterruptedException if the calling thread is interrupted while waiting for forks.
     */
    public boolean drainOneRound() throws InterruptedException {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var futures = databaseRegistry.allTransactionManagers().stream()
                    .map(tm -> executor.submit(() -> drainBatch(tm) > 0))
                    .toList();
            boolean any = false;
            for (var f : futures) {
                try {
                    any |= f.get();
                } catch (ExecutionException e) {
                    throw new RuntimeException("Handling worker threw", e.getCause());
                }
            }
            return any;
        }
    }

    private int drainBatch(TransactionManager tm) throws InterruptedException {
        final var now = clock.instant();
        final List<EventNotification> notifications =
                eventNotificationRepository.findDue(tm.shardIdentifier, batchSize, now);
        if (notifications.isEmpty()) return 0;

        // Pre-flight bucket: rows whose deadline has already passed never get invoked.
        final var preflightExpired = new ArrayList<EventNotification>();
        final var toInvoke = new ArrayList<EventNotification>();
        for (var n : notifications) {
            if (now.isAfter(n.eventDate.plus(retentionWindow))) {
                preflightExpired.add(n);
            } else {
                toInvoke.add(n);
            }
        }

        // Parallel handler invocations; each fork returns the row plus a SUCCEEDED/FAILED tag.
        // EXPIRE-vs-RETRY for failures is decided post-invocation against postInvokeNow (below).
        // Notifications rather than bare ids: DELIVERY_LAG needs each row's eventDate and handler.
        final var succeeded = new ArrayList<EventNotification>();
        final var failedNotifications = new ArrayList<EventNotification>();
        if (!toInvoke.isEmpty()) {
            if (handlerTimeoutEnabled) {
                invokeWithinLimits(toInvoke, succeeded, failedNotifications);
            } else {
                invokeWithoutLimit(toInvoke, succeeded, failedNotifications);
            }
        }

        // Capture the timestamp *after* all invocations complete or run out of time. Used for both the
        // EXPIRE-vs-RETRY decision and the actual UPDATE values, so that next_retry_at is
        // genuinely in the future relative to wall-clock time even when handlers ran longer
        // than Backoff(...). Otherwise we'd thrash: re-fetching the same rows immediately
        // because their next_retry_at landed in the past while we were invoking handlers.
        final var postInvokeNow = clock.instant();

        // Bucket failures into RETRY (per existing attempts, so each bucket shares one
        // resolved next_retry_at) vs EXPIRE (proposed retry would land past the deadline).
        final var failedExpired = new ArrayList<EventNotification>();
        final var failedRetryByAttempts = new HashMap<Integer, List<EventNotification>>();
        for (var n : failedNotifications) {
            final var deadline = n.eventDate.plus(retentionWindow);
            final var proposedNextRetry = postInvokeNow.plus(Backoff.delay(n.attempts + 1, maxBackoffCap));
            if (proposedNextRetry.isAfter(deadline)) {
                failedExpired.add(n);
            } else {
                failedRetryByAttempts
                        .computeIfAbsent(n.attempts, _ -> new ArrayList<>())
                        .add(n);
            }
        }

        // One batch UPDATE per non-empty bucket. Repository methods short-circuit on empty.
        eventNotificationRepository.markExpiredAllPreflight(idsOf(preflightExpired), postInvokeNow, tm.shardIdentifier);
        eventNotificationRepository.markSucceededAll(idsOf(succeeded), postInvokeNow, tm.shardIdentifier);
        eventNotificationRepository.markExpiredAllPostFailure(idsOf(failedExpired), postInvokeNow, tm.shardIdentifier);
        for (var entry : failedRetryByAttempts.entrySet()) {
            final var newAttempts = entry.getKey() + 1;
            final var nextRetry = postInvokeNow.plus(Backoff.delay(newAttempts, maxBackoffCap));
            eventNotificationRepository.markFailedBucket(
                    idsOf(entry.getValue()), nextRetry, postInvokeNow, tm.shardIdentifier);
        }

        recordHandled(preflightExpired, OUTCOME_EXPIRED_PREFLIGHT);
        recordHandled(succeeded, OUTCOME_SUCCEEDED);
        recordHandled(failedExpired, OUTCOME_EXPIRED_POSTFAILURE);
        failedRetryByAttempts.values().forEach(rows -> recordHandled(rows, OUTCOME_FAILED_RETRY));

        // Expiry is the only outcome that loses data, and it used to be the only one with no log at
        // all - a handler that could never succeed (a missing optional dependency, say) produced
        // thousands of ERROR lines while retrying and then nothing whatsoever at the moment its
        // event was discarded. Deliberately grouped per handler rather than per row: an expiry
        // batch after an outage can be large, and one line per notification would bury the point.
        logDiscarded(failedExpired, "exhausted the retention window after repeated handler failures");
        logDiscarded(preflightExpired, "was already past the retention window when it was claimed");

        for (var n : succeeded) {
            DELIVERY_LAG.record(
                    Duration.between(n.eventDate, postInvokeNow).toNanos() / NANOS_PER_SECOND,
                    Attributes.of(HANDLER_KEY, n.handlerName));
        }

        return notifications.size();
    }

    /**
     * Today's way with the limit turned off: every call runs to its end, however long that takes,
     * and the batch is written only after the last one returns.
     */
    private void invokeWithoutLimit(
            List<EventNotification> toInvoke,
            List<EventNotification> succeeded,
            List<EventNotification> failedNotifications)
            throws InterruptedException {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var futures = toInvoke.stream()
                    .map(n -> executor.submit(() -> classify(n, null)))
                    .toList();
            // Indexed rather than for-each so a fork that died without producing an Outcome can
            // still be attributed to its notification.
            for (int i = 0; i < futures.size(); i++) {
                final var n = toInvoke.get(i);
                try {
                    sort(futures.get(i).get(), succeeded, failedNotifications);
                } catch (ExecutionException e) {
                    died(n, e, failedNotifications);
                }
            }
        }
    }

    /**
     * Every call in parallel, each waited for only until its time limit, counted from the moment
     * it started. A call still running then is given up on: interrupted, recorded as a failure,
     * and left to end on its own.
     *
     * <p>Deliberately not a try-with-resources executor: its {@code close()} waits for every task,
     * which is exactly the wait on a stuck handler this method exists to avoid. The executor is
     * shut down without waiting instead; an abandoned call keeps its virtual thread until it ends.
     */
    private void invokeWithinLimits(
            List<EventNotification> toInvoke,
            List<EventNotification> succeeded,
            List<EventNotification> failedNotifications)
            throws InterruptedException {
        final var executor = Executors.newVirtualThreadPerTaskExecutor();
        var waited = false;
        try {
            final var calls = new ArrayList<Call>(toInvoke.size());
            for (var n : toInvoke) {
                final var call = new Call(
                        n, eventHandlerRegistry.timeoutFor(n.handlerName).orElse(handlerTimeout));
                call.future = executor.submit(() -> classify(n, call));
                calls.add(call);
            }
            for (var call : calls) {
                try {
                    sort(awaitWithinLimit(call), succeeded, failedNotifications);
                } catch (ExecutionException e) {
                    died(call.notification, e, failedNotifications);
                }
            }
            waited = true;
        } finally {
            if (waited) {
                executor.shutdown();
            } else {
                // Interrupted while waiting - the scheduler is stopping. Interrupt the calls still
                // running, as a try-with-resources close() would, but don't wait for them.
                executor.shutdownNow();
            }
        }
    }

    /**
     * The call's outcome, or a failure once it has run past its limit. The limit counts from the
     * moment the call starts; a call that has not even started by then (no carrier free to run
     * it) is given up on as well, counted from when it was handed over.
     */
    private Outcome awaitWithinLimit(Call call) throws InterruptedException, ExecutionException {
        final var limitNanos = nanosAtMost(call.limit);
        while (true) {
            final var started = call.started();
            final var from = started ? call.startedNanos : call.submittedNanos;
            // elapsed first: from + limitNanos could overflow for a limit of centuries
            final var remaining = limitNanos - (System.nanoTime() - from);
            try {
                return call.future.get(Math.max(remaining, 0L), TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                if (!started && call.started()) {
                    continue; // it started meanwhile: its limit counts from then
                }
                if (!call.abandon()) {
                    // Lost the race to the call itself: it ended just now, and its outcome is
                    // being handed over - a matter of microseconds, so wait for it.
                    return call.future.get();
                }
                call.future.cancel(true);
                final var waitedNanos = System.nanoTime() - from;
                final var n = call.notification;
                LOG.warn(
                        "Handler '{}' timed out after {} while processing event {} (attempts={})",
                        n.handlerName,
                        call.limit,
                        n.eventId,
                        n.attempts);
                HANDLER_DURATION.record(
                        waitedNanos / NANOS_PER_SECOND,
                        Attributes.of(HANDLER_KEY, n.handlerName, OUTCOME_KEY, OUTCOME_TIMED_OUT));
                return new Outcome(n, Outcome.Kind.FAILED);
            }
        }
    }

    /** A limit too long to count in nanoseconds (about 292 years) is waited for as forever. */
    private static long nanosAtMost(Duration limit) {
        try {
            return limit.toNanos();
        } catch (ArithmeticException tooLong) {
            return Long.MAX_VALUE;
        }
    }

    private static void sort(
            Outcome outcome, List<EventNotification> succeeded, List<EventNotification> failedNotifications) {
        if (outcome.kind == Outcome.Kind.SUCCEEDED) {
            succeeded.add(outcome.notification);
        } else {
            failedNotifications.add(outcome.notification);
        }
    }

    /**
     * The fork died outside classify()'s reach. This is NOT swallowing the throwable -
     * FutureTask.run() already caught it one frame below and stored it as this future's outcome;
     * all we do is decide what it means for this row. Rethrowing here instead would abort the
     * loop before the state UPDATEs, discarding the decisions already made for every healthy
     * sibling in the batch - which, since their handlers have already run, means they are
     * re-invoked successfully once per poll forever.
     */
    private static void died(EventNotification n, ExecutionException e, List<EventNotification> failedNotifications) {
        LOG.error(
                "Handler '{}' died while processing event {} (attempts={}); recording FAILED",
                n.handlerName,
                n.eventId,
                n.attempts,
                e.getCause());
        failedNotifications.add(n);
    }

    /**
     * One handler call under a time limit. Whoever moves it out of {@code RUNNING} first owns its
     * outcome: the call itself when it ends in time, or the waiting job when the limit passes.
     * The loser stays silent, so a timed-out call is logged and measured exactly once, by the job,
     * and a call the job gave up on before it began never runs at all.
     */
    private static final class Call {
        private static final int NEW = 0;
        private static final int RUNNING = 1;
        private static final int ENDED = 2;
        private static final int ABANDONED = 3;

        final EventNotification notification;
        final Duration limit;
        final long submittedNanos = System.nanoTime();
        final AtomicInteger state = new AtomicInteger(NEW);
        volatile long startedNanos;
        Future<Outcome> future;

        Call(EventNotification notification, Duration limit) {
            this.notification = notification;
            this.limit = limit;
        }

        /** Called by the call itself first thing; false if the job already gave up on it. */
        boolean start() {
            startedNanos = System.nanoTime(); // written before the state, so a reader of RUNNING sees it
            return state.compareAndSet(NEW, RUNNING);
        }

        boolean started() {
            return state.get() != NEW;
        }

        /** Called by the call once the handler returned or threw; false if the job gave up first. */
        boolean end() {
            return state.compareAndSet(RUNNING, ENDED);
        }

        /** Called by the job when the limit has passed; false if the call ended first. */
        boolean abandon() {
            return state.compareAndSet(NEW, ABANDONED) || state.compareAndSet(RUNNING, ABANDONED);
        }
    }

    /**
     * Reports discarded notifications at ERROR, one line per handler, naming the count and one
     * example event so the loss is traceable back to a specific handler and payload.
     *
     * @param rows the notifications transitioned to EXPIRED.
     * @param reason why they were discarded, phrased to complete "... because it {reason}".
     */
    private void logDiscarded(List<EventNotification> rows, String reason) {
        if (rows.isEmpty()) {
            return;
        }
        final var byHandler = new HashMap<String, List<EventNotification>>();
        for (var n : rows) {
            byHandler.computeIfAbsent(n.handlerName, _ -> new ArrayList<>()).add(n);
        }
        byHandler.forEach((handler, discarded) -> LOG.error(
                "DISCARDED {} event notification(s) for handler '{}' - each {} ({}). "
                        + "These events will never be delivered. Example event: {} (attempts={}).",
                discarded.size(),
                handler,
                reason,
                retentionWindow,
                discarded.getFirst().eventId,
                discarded.getFirst().attempts));
    }

    private static List<UUID> idsOf(List<EventNotification> notifications) {
        return notifications.stream().map(n -> n.id).toList();
    }

    /**
     * Emits {@link #HANDLED} for one outcome bucket, broken down by handler. Grouped rather than
     * incremented per row so a 100-row batch costs one counter add per distinct handler, not one
     * per notification.
     */
    private static void recordHandled(List<EventNotification> rows, String outcome) {
        if (rows.isEmpty()) {
            return;
        }
        final var countsByHandler = new HashMap<String, Long>();
        for (var n : rows) {
            countsByHandler.merge(n.handlerName, 1L, Long::sum);
        }
        countsByHandler.forEach(
                (handler, count) -> HANDLED.add(count, Attributes.of(OUTCOME_KEY, outcome, HANDLER_KEY, handler)));
    }

    /**
     * Runs one handler call and reports how it went. {@code call} is null with the time limit
     * turned off. Under a limit, the call reports only if it ended before the job gave up on it;
     * otherwise the job has already logged and measured it as timed out, and the call stays
     * silent - whatever it ends with, an interrupt included.
     */
    private Outcome classify(EventNotification n, Call call) {
        if (call != null && !call.start()) {
            // The job gave up on this call before it began; it is recorded as failed already.
            return new Outcome(n, Outcome.Kind.FAILED);
        }
        // System.nanoTime, not the injected Clock: this is an elapsed-time measurement, and the
        // Clock exists for business timestamps (and is a VirtualClock in tests).
        final var startNanos = call != null ? call.startedNanos : System.nanoTime();
        Throwable failure = null;
        try {
            invoke(n);
        } catch (Throwable t) {
            failure = t;
        }
        if (call != null && !call.end()) {
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return new Outcome(n, Outcome.Kind.FAILED);
        }
        final var outcome = report(n, failure);
        HANDLER_DURATION.record(
                (System.nanoTime() - startNanos) / NANOS_PER_SECOND,
                Attributes.of(
                        HANDLER_KEY,
                        n.handlerName,
                        OUTCOME_KEY,
                        outcome.kind == Outcome.Kind.SUCCEEDED ? OUTCOME_SUCCEEDED : OUTCOME_FAILED));
        return outcome;
    }

    private Outcome report(EventNotification n, Throwable failure) {
        if (failure == null) {
            return new Outcome(n, Outcome.Kind.SUCCEEDED);
        }
        if (failure instanceof InterruptedException) {
            // Preserve interrupt status so the worker's continuation observes shutdown.
            Thread.currentThread().interrupt();
            LOG.warn("Handler '{}' interrupted while processing event {}", n.handlerName, n.eventId);
            return new Outcome(n, Outcome.Kind.FAILED);
        }
        if (failure instanceof Exception e) {
            LOG.warn(
                    "Handler '{}' threw {} while processing event {} (attempts={}): {}",
                    n.handlerName,
                    e.getClass().getSimpleName(),
                    n.eventId,
                    n.attempts,
                    e.getMessage(),
                    e);
            return new Outcome(n, Outcome.Kind.FAILED);
        }
        // An Error from user handler code is a failure of ONE notification, not of the batch or
        // the shard. Left uncaught it still reaches the collection loop, which records the same
        // FAILED for the same row - this arm exists so the log line can name the handler, the
        // event and the attempt count instead of being a generic post-mortem.
        //
        // Deliberately NOT guarded by a Reactor/RxJava-style throwIfFatal: their fatal sets are
        // {VirtualMachineError, ThreadDeath, LinkageError}, and NoClassDefFoundError IS a
        // LinkageError - i.e. precisely the case this arm exists to absorb. Rethrowing a "fatal"
        // subset here would also be inert, because db-scheduler catches Throwable in the frame
        // that calls execute() (ExecutePicked) and reschedules regardless. Compare Jackson's
        // ExceptionUtil.isFatal, which treats a corrupt class as fatal but a merely missing one as
        // a recoverable per-item failure.
        LOG.error(
                "Handler '{}' threw Error {} while processing event {} (attempts={}): {}",
                n.handlerName,
                failure.getClass().getSimpleName(),
                n.eventId,
                n.attempts,
                failure.getMessage(),
                failure);
        return new Outcome(n, Outcome.Kind.FAILED);
    }

    private record Outcome(EventNotification notification, Kind kind) {
        enum Kind {
            SUCCEEDED,
            FAILED
        }
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private void invoke(EventNotification notification) throws Exception {
        final EventHandler<?> handler = eventHandlerRegistry.handlerFor(notification.handlerName);
        if (handler == null) {
            throw new IllegalStateException("No handler registered with name: " + notification.handlerName + " (event "
                    + notification.eventId + ")");
        }
        final var typedEvent = objectMapper.treeToValue(notification.payload, handler.eventType());
        final EventEnvelope envelope = eventEnvelope()
                .event(typedEvent)
                .eventId(notification.eventId)
                .namespace(notification.namespace)
                .actionId(notification.actionId)
                .actionName(notification.actionName)
                .actionParams(notification.actionParams)
                .startedDate(notification.startedDate)
                .completionDate(notification.completionDate)
                .modelId(notification.modelId)
                .modelType(notification.modelType)
                .eventDate(notification.eventDate)
                .build();
        handler.handle(envelope);
    }

    private static boolean shouldStop(ExecutionContext ctx) {
        return ctx.getSchedulerState().isShuttingDown()
                || Thread.currentThread().isInterrupted();
    }

    /** {@return a fresh builder for {@link EventHandlingJob}} */
    public static Builder eventHandlingJob() {
        return new Builder();
    }

    /** Fluent builder for {@link EventHandlingJob}. Obtain via {@link #eventHandlingJob()}. */
    public static final class Builder {
        private String name = DEFAULT_NAME;
        private Duration pollDelay = DEFAULT_POLL_DELAY;
        private int batchSize = DEFAULT_BATCH_SIZE;
        private Duration maxBackoffCap = DEFAULT_MAX_BACKOFF_CAP;
        private Duration retentionWindow = DEFAULT_RETENTION_WINDOW;
        private Duration handlerTimeout = DEFAULT_HANDLER_TIMEOUT;
        private boolean handlerTimeoutEnabled = true;
        private DatabaseRegistry databaseRegistry;
        private EventHandlerRegistry eventHandlerRegistry;
        private ObjectMapper objectMapper;
        private Clock clock;

        private Builder() {}

        /**
         * Sets the db-scheduler task name.
         *
         * @param name db-scheduler task name (must be cluster-unique).
         * @return this builder, for chaining.
         */
        public Builder name(String name) {
            this.name = name;
            return this;
        }

        /**
         * The duration governs both how long {@code execute()} sleeps between rounds when a
         * round produced no work, and (by way of {@link FixedDelay}) how long db-scheduler
         * waits before re-running {@code execute()} if it ever returns. Default 1 second.
         *
         * @param pollDelay the polling delay.
         * @return this builder, for chaining.
         */
        public Builder pollDelay(Duration pollDelay) {
            this.pollDelay = pollDelay;
            return this;
        }

        /**
         * Sets the per-round batch size.
         *
         * @param batchSize max notifications read per shard per round.
         * @return this builder, for chaining.
         */
        public Builder batchSize(int batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        /**
         * Upper bound on the exponential-backoff retry delay. The curve doubles from 30s and
         * is capped at this value. Default: 5 minutes.
         *
         * @param maxBackoffCap the cap on retry delay.
         * @return this builder, for chaining.
         */
        public Builder maxBackoffCap(Duration maxBackoffCap) {
            this.maxBackoffCap = maxBackoffCap;
            return this;
        }

        /**
         * How long after {@code event_date} the dispatch job will keep retrying a row before
         * giving up and transitioning it to EXPIRED. Default: 7 days.
         *
         * @param retentionWindow the retention window.
         * @return this builder, for chaining.
         */
        public Builder retentionWindow(Duration retentionWindow) {
            this.retentionWindow = retentionWindow;
            return this;
        }

        /**
         * How long one handler call may run before the job stops waiting for it, counted from the
         * moment it starts. A handler's own {@link EventHandler#timeout()} wins over this. A call
         * that runs longer is interrupted and recorded as failed, as if the handler had thrown, so
         * one stuck handler cannot hold back the rest of its batch or later rounds. Default: 1
         * minute. Zero or less is refused; to turn the limit off, use
         * {@link #handlerTimeoutEnabled(boolean)}.
         *
         * @param handlerTimeout the time limit for one handler call.
         * @return this builder, for chaining.
         */
        public Builder handlerTimeout(Duration handlerTimeout) {
            this.handlerTimeout = handlerTimeout;
            return this;
        }

        /**
         * Whether handler calls are limited at all. Default: {@code true}. With {@code false} no
         * call is limited, not even a handler's own {@link EventHandler#timeout()}: the job waits
         * for every call however long it takes, and a call that never returns stops all handling.
         *
         * @param handlerTimeoutEnabled {@code false} to turn every time limit off.
         * @return this builder, for chaining.
         */
        public Builder handlerTimeoutEnabled(boolean handlerTimeoutEnabled) {
            this.handlerTimeoutEnabled = handlerTimeoutEnabled;
            return this;
        }

        /**
         * Sets the database registry.
         *
         * @param databaseRegistry the per-shard connection pools / transaction managers.
         * @return this builder, for chaining.
         */
        public Builder databaseRegistry(DatabaseRegistry databaseRegistry) {
            this.databaseRegistry = databaseRegistry;
            return this;
        }

        /**
         * Sets the event handler registry.
         *
         * @param eventHandlerRegistry the registry of handlers used to dispatch notifications.
         * @return this builder, for chaining.
         */
        public Builder eventHandlerRegistry(EventHandlerRegistry eventHandlerRegistry) {
            this.eventHandlerRegistry = eventHandlerRegistry;
            return this;
        }

        /**
         * Used by the dispatch job to deserialize the notification's denormalized
         * {@code payload} into the handler's typed event class. The same mapper used by the
         * persister at write time should normally be passed here so round-tripping just
         * works.
         *
         * @param objectMapper the Jackson mapper.
         * @return this builder, for chaining.
         */
        public Builder objectMapper(ObjectMapper objectMapper) {
            this.objectMapper = objectMapper;
            return this;
        }

        /**
         * Sets the clock.
         *
         * @param clock the system clock used for retention/backoff timestamps.
         * @return this builder, for chaining.
         */
        public Builder clock(Clock clock) {
            this.clock = clock;
            return this;
        }

        /** {@return a configured {@link EventHandlingJob}} */
        public EventHandlingJob build() {
            return new EventHandlingJob(this);
        }
    }
}
