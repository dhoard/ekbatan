package io.ekbatan.test.local_event_handler;

import static io.ekbatan.core.action.ActionExecutor.Builder.actionExecutor;
import static io.ekbatan.core.action.ActionRegistry.Builder.actionRegistry;
import static io.ekbatan.core.repository.RepositoryRegistry.Builder.repositoryRegistry;
import static io.ekbatan.events.localeventhandler.EventHandlerRegistry.eventHandlerRegistry;
import static io.ekbatan.events.localeventhandler.job.EventFanoutJob.eventFanoutJob;
import static io.ekbatan.events.localeventhandler.job.EventHandlingJob.eventHandlingJob;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.github.kagkarlsson.scheduler.SchedulerState;
import com.github.kagkarlsson.scheduler.task.ExecutionContext;
import io.ekbatan.core.action.ActionExecutor;
import io.ekbatan.core.repository.AbstractRepository;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.core.shard.ShardIdentifier;
import io.ekbatan.core.shard.ShardedUUID;
import io.ekbatan.distributedjobs.JobRegistry;
import io.ekbatan.events.localeventhandler.EventHandlerRegistry;
import io.ekbatan.events.localeventhandler.job.EventHandlingJob;
import io.ekbatan.test.local_event_handler.audit.models.AuditEntry;
import io.ekbatan.test.local_event_handler.note.action.NoteCreateAction;
import io.ekbatan.test.local_event_handler.note.handler.NoteCreatedAuditEntryHandler;
import io.ekbatan.test.local_event_handler.note.handler.NoteCreatedAuditHandler;
import io.ekbatan.test.local_event_handler.note.models.Note;
import io.ekbatan.test.local_event_handler.widget.action.WidgetAwkwardAction;
import io.ekbatan.test.local_event_handler.widget.action.WidgetBookAction;
import io.ekbatan.test.local_event_handler.widget.action.WidgetCreateAction;
import io.ekbatan.test.local_event_handler.widget.handler.AlwaysFailingWidgetCreatedHandler;
import io.ekbatan.test.local_event_handler.widget.handler.ErrorThrowingWidgetCreatedHandler;
import io.ekbatan.test.local_event_handler.widget.handler.FlakyWidgetCreatedHandler;
import io.ekbatan.test.local_event_handler.widget.handler.SleepingWidgetCreatedHandler;
import io.ekbatan.test.local_event_handler.widget.handler.SlowAlwaysFailingHandler;
import io.ekbatan.test.local_event_handler.widget.handler.StuckWidgetCreatedHandler;
import io.ekbatan.test.local_event_handler.widget.handler.WidgetAwkwardHandler;
import io.ekbatan.test.local_event_handler.widget.handler.WidgetBookedHandler;
import io.ekbatan.test.local_event_handler.widget.handler.WidgetCreatedAutoNoteHandler;
import io.ekbatan.test.local_event_handler.widget.handler.WidgetCreatedEmailHandler;
import io.ekbatan.test.local_event_handler.widget.handler.WidgetCreatedIndexerHandler;
import io.ekbatan.test.local_event_handler.widget.models.Widget;
import io.ekbatan.test.local_event_handler.widget.models.events.WidgetAwkwardEvent;
import io.ekbatan.testsupport.time.VirtualClock;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.jooq.SQLDialect;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.json.JsonMapper;

public abstract class BaseLocalEventHandlerIntegrationTest {

    protected final DatabaseRegistry databaseRegistry;
    protected final List<ShardIdentifier> shards;
    protected final AbstractRepository<Widget, ?, ?, UUID> widgetRepo;
    protected final AbstractRepository<Note, ?, ?, UUID> noteRepo;
    protected final AbstractRepository<AuditEntry, ?, ?, UUID> auditEntryRepo;
    protected final ObjectMapper objectMapper;
    protected final ActionExecutor executor;

    protected BaseLocalEventHandlerIntegrationTest(
            DatabaseRegistry databaseRegistry,
            List<ShardIdentifier> shards,
            AbstractRepository<Widget, ?, ?, UUID> widgetRepo,
            AbstractRepository<Note, ?, ?, UUID> noteRepo,
            AbstractRepository<AuditEntry, ?, ?, UUID> auditEntryRepo) {
        this.databaseRegistry = databaseRegistry;
        this.shards = List.copyOf(shards);
        this.widgetRepo = widgetRepo;
        this.noteRepo = noteRepo;
        this.auditEntryRepo = auditEntryRepo;
        this.objectMapper = new ObjectMapper();

        this.executor = newActionExecutor(Clock.systemUTC());
    }

    private ActionExecutor newActionExecutor(Clock clock) {
        return actionExecutor()
                .namespace("test.local_event_handler")
                .databaseRegistry(databaseRegistry)
                .objectMapper(objectMapper)
                .clock(clock)
                .repositoryRegistry(repositoryRegistry()
                        .withModelRepository(Widget.class, widgetRepo)
                        .withModelRepository(Note.class, noteRepo)
                        .build())
                .actionRegistry(actionRegistry()
                        .withAction(WidgetCreateAction.class, new WidgetCreateAction(clock))
                        .withAction(NoteCreateAction.class, new NoteCreateAction(clock))
                        .withAction(WidgetAwkwardAction.class, new WidgetAwkwardAction(clock, widgetRepo))
                        .withAction(WidgetBookAction.class, new WidgetBookAction(clock, widgetRepo))
                        .build())
                .build();
    }

    @BeforeEach
    void cleanTables() throws Exception {
        truncateAllTables();
    }

    /** Truncate every table on every shard. */
    protected abstract void truncateAllTables() throws Exception;

    /** Count notifications in {@code state} on a single shard. */
    protected abstract long countNotificationsOnShard(String state, ShardIdentifier shard) throws Exception;

    /** Count {@code eventlog.events} rows by {@code delivered} flag on a single shard. */
    protected abstract long countEventsDeliveredOnShard(boolean delivered, ShardIdentifier shard) throws Exception;

    /** Sum across all shards. */
    protected long countNotifications(String state) throws Exception {
        long total = 0;
        for (var shard : shards) total += countNotificationsOnShard(state, shard);
        return total;
    }

    /** Sum across all shards. */
    protected long countEventsDelivered(boolean delivered) throws Exception {
        long total = 0;
        for (var shard : shards) total += countEventsDeliveredOnShard(delivered, shard);
        return total;
    }

    /** Cycle through the configured shards by index, so multi-shard tests spread items evenly. */
    private ShardIdentifier shardFor(int index) {
        return shards.get(index % shards.size());
    }

    private static ShardIdentifier shardOf(Widget widget) {
        return ShardedUUID.from(widget.id.getValue()).resolveShardIdentifier();
    }

    @Test
    void happy_path_action_to_dispatch_invokes_every_subscribed_handler() throws Exception {
        // GIVEN
        var emailHandler = new WidgetCreatedEmailHandler();
        var indexerHandler = new WidgetCreatedIndexerHandler();
        var registry = eventHandlerRegistry()
                .withHandler(emailHandler)
                .withHandler(indexerHandler)
                .build();

        var fanoutJob = eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build();
        var handlingJob = eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .clock(Clock.systemUTC())
                .build();

        // WHEN - three widgets, one per (cycled) shard
        var w1 = executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(0), "alpha", "red"));
        var w2 = executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(1), "beta", "green"));
        var w3 = executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(2), "gamma", "blue"));

        // THEN - every widget landed on the shard encoded in its ID
        assertThat(shardOf(w1)).isEqualTo(shardFor(0));
        assertThat(shardOf(w2)).isEqualTo(shardFor(1));
        assertThat(shardOf(w3)).isEqualTo(shardFor(2));
        assertThat(widgetRepo.findById(w1.id.getValue())).isPresent();
        assertThat(widgetRepo.findById(w2.id.getValue())).isPresent();
        assertThat(widgetRepo.findById(w3.id.getValue())).isPresent();
        assertThat(countEventsDelivered(false)).isEqualTo(3);
        assertThat(countEventsDelivered(true)).isZero();
        assertThat(countNotifications("PENDING")).isZero();

        // AND - each widget's source event is on its own shard
        assertThat(countEventsDeliveredOnShard(false, shardFor(0)))
                .as("undelivered events on shard 0")
                .isPositive();
        assertThat(countEventsDeliveredOnShard(false, shardFor(1)))
                .as("undelivered events on shard 1")
                .isPositive();

        // WHEN
        fanoutJob.drainOneRound();

        // THEN - fan-out flipped delivered=true on every shard, materialized 6 notifications
        assertThat(countEventsDelivered(false)).isZero();
        assertThat(countEventsDelivered(true)).isEqualTo(3);
        assertThat(countNotifications("PENDING")).isEqualTo(6);

        // AND - each shard has exactly the notifications for its own widget x 2 handlers
        for (int i = 0; i < 3; i++) {
            assertThat(countNotificationsOnShard("PENDING", shardFor(i)))
                    .as("PENDING notifications on shard " + i)
                    .isPositive();
        }

        // WHEN
        handlingJob.drainOneRound();

        // THEN - every notification reached SUCCEEDED, both handlers received all three widgets
        assertThat(countNotifications("SUCCEEDED")).isEqualTo(6);
        assertThat(countNotifications("PENDING")).isZero();
        assertThat(emailHandler.callCount()).isEqualTo(3);
        assertThat(indexerHandler.callCount()).isEqualTo(3);

        // AND
        assertThat(emailHandler.received().stream().map(e -> e.modelId))
                .containsExactlyInAnyOrder(
                        w1.id.getValue().toString(),
                        w2.id.getValue().toString(),
                        w3.id.getValue().toString());
        assertThat(emailHandler.received().stream().map(e -> e.name))
                .containsExactlyInAnyOrder("alpha", "beta", "gamma");
        assertThat(emailHandler.received().stream().map(e -> e.color))
                .containsExactlyInAnyOrder("red", "green", "blue");
    }

    /**
     * The awkward event - numbers a double cannot hold, text with every awkward kind of character -
     * from the action to the handler. The notification is a copy of the event row, as the database
     * keeps both; the handler is given every value exactly as written, and so are the action params.
     */
    @Test
    void the_awkward_event_reaches_the_handler_exactly() throws Exception {
        // GIVEN
        var handler = new WidgetAwkwardHandler();
        var registry = eventHandlerRegistry().withHandler(handler).build();
        var widget = executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(0), "alpha", "red"));
        var widgetId = widget.id.getValue();
        var shard = shardOf(widget);

        // WHEN
        executor.execute(() -> "tester", WidgetAwkwardAction.class, WidgetAwkwardAction.Params.of(widgetId));
        eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build()
                .drainOneRound();

        // THEN - the notification is the event row, as the database keeps both
        var where = "event_type = 'WidgetAwkwardEvent'";
        assertThat(storedText(shard, "event_notifications", "payload", where))
                .isEqualTo(storedText(shard, "events", "payload", where));
        assertThat(storedText(shard, "event_notifications", "action_params", where))
                .isEqualTo(storedText(shard, "events", "action_params", where));

        // WHEN
        eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .clock(Clock.systemUTC())
                .build()
                .drainOneRound();

        // THEN - every value exactly as written, scale and all
        assertThat(handler.received()).singleElement().satisfies(envelope -> {
            assertThat(envelope.event.values()).isEqualTo(new WidgetAwkwardEvent(widgetId.toString()).values());
            assertThat(objectMapper.treeToValue(envelope.actionParams, WidgetAwkwardAction.Params.class))
                    .isEqualTo(WidgetAwkwardAction.Params.of(widgetId));
        });
    }

    /**
     * A time with an offset in an event. The event row keeps the offset as written; what a handler
     * gets back is decided by the Jackson mapper the handling job is given: Jackson's default moves
     * the time to UTC (the same moment, the offset gone), and a mapper with
     * {@link DateTimeFeature#ADJUST_DATES_TO_CONTEXT_TIME_ZONE} turned off keeps it. The docs say so.
     */
    @Test
    void a_time_with_an_offset_is_handed_over_as_the_mapper_reads_it() throws Exception {
        // GIVEN - a pickup at 2 pm on a clock 3:30 ahead of UTC
        var pickupAt = OffsetDateTime.parse("2026-03-14T14:00:00+03:30");
        var jacksonDefault = new ObjectMapper();
        var keepsTheOffset = JsonMapper.builder()
                .disable(DateTimeFeature.ADJUST_DATES_TO_CONTEXT_TIME_ZONE)
                .build();

        // WHEN
        var fromDefault = pickupAtHandedOver(pickupAt, jacksonDefault);
        var fromKeeping = pickupAtHandedOver(pickupAt, keepsTheOffset);

        // THEN - the row keeps the offset; the default mapper gives the moment in UTC, the other as written
        System.out.println("PROBE offset.default: " + fromDefault);
        System.out.println("PROBE offset.kept: " + fromKeeping);
        assertThat(fromDefault).isEqualTo(OffsetDateTime.parse("2026-03-14T10:30:00Z"));
        assertThat(fromKeeping).isEqualTo(pickupAt);
    }

    /** Books a new widget for {@code pickupAt} and returns the time the handler is given. */
    private OffsetDateTime pickupAtHandedOver(OffsetDateTime pickupAt, ObjectMapper mapper) throws Exception {
        var handler = new WidgetBookedHandler();
        var registry = eventHandlerRegistry().withHandler(handler).build();
        var widget = executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(0), "booked", "red"));
        var widgetId = widget.id.getValue();
        executor.execute(() -> "tester", WidgetBookAction.class, new WidgetBookAction.Params(widgetId, pickupAt));
        eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build()
                .drainOneRound();
        var stored = storedText(
                shardOf(widget),
                "events",
                "payload",
                "event_type = 'WidgetBookedEvent' and model_id = '" + widgetId + "'");
        System.out.println("PROBE offset.stored: " + stored);
        assertThat(stored).contains("2026-03-14T14:00:00+03:30");
        eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(mapper)
                .clock(Clock.systemUTC())
                .build()
                .drainOneRound();
        return handler.received().stream()
                .filter(event -> event.modelId.equals(widgetId.toString()))
                .findFirst()
                .orElseThrow()
                .pickupAt;
    }

    /** One JSON column of one row, as the database keeps the text. */
    private String storedText(ShardIdentifier shard, String table, String column, String where) {
        var db = databaseRegistry.primary.get(shard);
        var select = db.dialect().family() == SQLDialect.POSTGRES ? column + "::text" : column;
        return db.resultQuery("select " + select + " from eventlog." + table + " where " + where)
                .fetchSingle(0, String.class);
    }

    @Test
    void zero_subscribers_for_event_type_leaves_events_available_for_later_fanout() throws Exception {
        // GIVEN
        var registry = eventHandlerRegistry().build();

        var fanoutJob = eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build();

        // WHEN - one widget per shard
        for (int i = 0; i < shards.size(); i++) {
            executor.execute(
                    () -> "tester",
                    WidgetCreateAction.class,
                    new WidgetCreateAction.Params(shardFor(i), "name-" + i, "red"));
        }
        fanoutJob.drainOneRound();

        // THEN - events with no current subscribers remain undelivered
        assertThat(countEventsDelivered(false)).isEqualTo(shards.size());
        assertThat(countEventsDelivered(true)).isZero();
        assertThat(countNotifications("PENDING")).isZero();

        // WHEN - a handler for that event type is registered later
        var emailHandler = new WidgetCreatedEmailHandler();
        var laterRegistry = eventHandlerRegistry().withHandler(emailHandler).build();
        var laterFanoutJob = eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(laterRegistry)
                .clock(Clock.systemUTC())
                .build();
        laterFanoutJob.drainOneRound();

        // THEN - the previously unhandled events are fanned out to the new handler
        assertThat(countEventsDelivered(false)).isZero();
        assertThat(countEventsDelivered(true)).isEqualTo(shards.size());
        assertThat(countNotifications("PENDING")).isEqualTo(shards.size());
    }

    @Test
    void flaky_handler_is_retried_until_it_succeeds() throws Exception {
        // GIVEN
        var flakyHandler = new FlakyWidgetCreatedHandler(2);
        var registry = eventHandlerRegistry().withHandler(flakyHandler).build();

        var fanoutJob = eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build();
        var handlingJob = eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .maxBackoffCap(Duration.ofMillis(10))
                .clock(Clock.systemUTC())
                .build();

        // WHEN
        executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(0), "alpha", "red"));
        fanoutJob.drainOneRound();
        assertThat(countNotifications("PENDING")).isEqualTo(1);

        await().atMost(Duration.ofSeconds(5))
                .pollInterval(Duration.ofMillis(20))
                .untilAsserted(() -> {
                    handlingJob.drainOneRound();
                    assertThat(countNotifications("SUCCEEDED")).isEqualTo(1);
                });

        // THEN
        assertThat(flakyHandler.callCount()).isEqualTo(3);
        assertThat(countNotifications("FAILED")).isZero();
    }

    @Test
    void event_past_retention_is_expired_without_invoking_handler() throws Exception {
        // GIVEN
        var emailHandler = new WidgetCreatedEmailHandler();
        var registry = eventHandlerRegistry().withHandler(emailHandler).build();

        var fanoutJob = eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build();
        var handlingJob = eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .retentionWindow(Duration.ofSeconds(7))
                .clock(Clock.fixed(Instant.now().plusSeconds(60), ZoneOffset.UTC))
                .build();

        // WHEN
        executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(0), "alpha", "red"));
        fanoutJob.drainOneRound();
        assertThat(countNotifications("PENDING")).isEqualTo(1);

        handlingJob.drainOneRound();

        // THEN
        assertThat(countNotifications("EXPIRED")).isEqualTo(1);
        assertThat(countNotifications("SUCCEEDED")).isZero();
        assertThat(emailHandler.callCount()).isZero();
    }

    @Test
    void always_failing_handler_eventually_expires_and_stops_retrying() throws Exception {
        // GIVEN
        var failingHandler = new AlwaysFailingWidgetCreatedHandler();
        var registry = eventHandlerRegistry().withHandler(failingHandler).build();

        var fanoutJob = eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build();
        var handlingJob = eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .maxBackoffCap(Duration.ofMillis(5))
                .retentionWindow(Duration.ofMillis(200))
                .clock(Clock.systemUTC())
                .build();

        // WHEN
        executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(0), "alpha", "red"));
        fanoutJob.drainOneRound();

        await().atMost(Duration.ofSeconds(5))
                .pollInterval(Duration.ofMillis(20))
                .untilAsserted(() -> {
                    handlingJob.drainOneRound();
                    assertThat(countNotifications("EXPIRED")).isEqualTo(1);
                });

        // THEN
        assertThat(countNotifications("FAILED")).isZero();
        assertThat(countNotifications("SUCCEEDED")).isZero();

        // AND
        var callsBefore = failingHandler.callCount();
        handlingJob.drainOneRound();
        assertThat(failingHandler.callCount()).isEqualTo(callsBefore);
    }

    /**
     * A handler throwing an {@link Error} must fail its own notification and nothing else.
     *
     * <p>Before this was fixed, the Error escaped {@code classify()} (which caught {@code Exception},
     * and {@code Error} is not an {@code Exception}), surfaced at {@code Future.get()} as an
     * {@code ExecutionException}, and was rethrown upstream of every state UPDATE - so the whole
     * batch was discarded with zero rows written. The sibling handler below had already run
     * successfully; its success was simply never recorded, so it was re-invoked on every poll,
     * forever, turning at-least-once delivery into at-once-per-second-forever.
     */
    @Test
    void an_error_from_one_handler_does_not_discard_the_rest_of_its_batch() throws Exception {
        // GIVEN two handlers for the same event, so both notifications land in one batch on one
        // shard - one throws NoClassDefFoundError, the other succeeds
        var errorHandler = new ErrorThrowingWidgetCreatedHandler();
        var emailHandler = new WidgetCreatedEmailHandler();
        var registry = eventHandlerRegistry()
                .withHandler(errorHandler)
                .withHandler(emailHandler)
                .build();

        var fanoutJob = eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build();
        var handlingJob = eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .clock(Clock.systemUTC())
                .build();

        // WHEN
        executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(0), "alpha", "red"));
        fanoutJob.drainOneRound();
        handlingJob.drainOneRound();

        // THEN both handlers ran, and the healthy one's success survived its sibling's Error
        assertThat(errorHandler.callCount()).isEqualTo(1);
        assertThat(emailHandler.callCount()).isEqualTo(1);
        assertThat(countNotifications("SUCCEEDED")).isEqualTo(1);
        assertThat(countNotifications("FAILED")).isEqualTo(1);

        // AND the next poll makes progress rather than re-processing the identical batch: the
        // succeeded notification is not re-delivered
        handlingJob.drainOneRound();
        assertThat(emailHandler.callCount()).isEqualTo(1);
        assertThat(countNotifications("SUCCEEDED")).isEqualTo(1);
    }

    @Test
    void preflight_expiration_handles_multiple_events_in_one_batch() throws Exception {
        // GIVEN
        var emailHandler = new WidgetCreatedEmailHandler();
        var registry = eventHandlerRegistry().withHandler(emailHandler).build();

        var fanoutJob = eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build();
        var handlingJob = eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .retentionWindow(Duration.ofSeconds(7))
                .clock(Clock.fixed(Instant.now().plusSeconds(60), ZoneOffset.UTC))
                .build();

        // WHEN - three widgets across shards
        executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(0), "alpha", "red"));
        executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(1), "beta", "green"));
        executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(2), "gamma", "blue"));
        fanoutJob.drainOneRound();
        assertThat(countNotifications("PENDING")).isEqualTo(3);

        handlingJob.drainOneRound();

        // THEN
        assertThat(countNotifications("EXPIRED")).isEqualTo(3);
        assertThat(countNotifications("PENDING")).isZero();
        assertThat(countNotifications("SUCCEEDED")).isZero();
        assertThat(countNotifications("FAILED")).isZero();
        assertThat(emailHandler.callCount()).isZero();
    }

    @Test
    void post_failure_expiration_handles_multiple_events_in_one_batch() throws Exception {
        // GIVEN
        var failingHandler = new AlwaysFailingWidgetCreatedHandler();
        var registry = eventHandlerRegistry().withHandler(failingHandler).build();

        var fanoutJob = eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build();
        var handlingJob = eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .maxBackoffCap(Duration.ofMillis(5))
                .retentionWindow(Duration.ofMillis(200))
                .clock(Clock.systemUTC())
                .build();

        // WHEN - three widgets across shards
        executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(0), "alpha", "red"));
        executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(1), "beta", "green"));
        executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(2), "gamma", "blue"));
        fanoutJob.drainOneRound();
        assertThat(countNotifications("PENDING")).isEqualTo(3);

        await().atMost(Duration.ofSeconds(5))
                .pollInterval(Duration.ofMillis(20))
                .untilAsserted(() -> {
                    handlingJob.drainOneRound();
                    assertThat(countNotifications("EXPIRED")).isEqualTo(3);
                });

        // THEN
        assertThat(countNotifications("FAILED")).isZero();
        assertThat(countNotifications("SUCCEEDED")).isZero();
        assertThat(countNotifications("PENDING")).isZero();
    }

    @Test
    void slow_failing_handler_expires_using_post_invocation_time() throws Exception {
        // GIVEN
        var clock = new VirtualClock();
        clock.pauseAt(Instant.parse("2026-01-01T00:00:00Z"));
        var deterministicExecutor = newActionExecutor(clock);
        var slowFailing = new SlowAlwaysFailingHandler(Duration.ZERO, () -> clock.advance(Duration.ofMillis(100)));
        var registry = eventHandlerRegistry().withHandler(slowFailing).build();

        var fanoutJob = eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(clock)
                .build();
        var handlingJob = eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .maxBackoffCap(Duration.ofMillis(5))
                .retentionWindow(Duration.ofMillis(50))
                .clock(clock)
                .build();

        // WHEN
        deterministicExecutor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shardFor(0), "alpha", "red"));
        fanoutJob.drainOneRound();
        handlingJob.drainOneRound();

        // THEN
        await().atMost(Duration.ofSeconds(5))
                .pollInterval(Duration.ofMillis(20))
                .untilAsserted(() -> {
                    assertThat(slowFailing.callCount()).isEqualTo(1);
                    assertThat(countNotifications("EXPIRED")).isEqualTo(1);
                    assertThat(countNotifications("FAILED")).isZero();
                    assertThat(countNotifications("SUCCEEDED")).isZero();
                    assertThat(countNotifications("PENDING")).isZero();
                });
    }

    @Test
    void widget_handler_chains_into_note_action_and_note_handler_writes_audit_entry() throws Exception {
        // GIVEN
        var autoNoteHandler = new WidgetCreatedAutoNoteHandler(executor);
        var noteAuditHandler = new NoteCreatedAuditHandler();
        var noteAuditEntryHandler = new NoteCreatedAuditEntryHandler(auditEntryRepo, Clock.systemUTC());
        var registry = eventHandlerRegistry()
                .withHandler(autoNoteHandler)
                .withHandler(noteAuditHandler)
                .withHandler(noteAuditEntryHandler)
                .build();

        var fanoutJob = eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build();
        var handlingJob = eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .clock(Clock.systemUTC())
                .build();

        // WHEN - widget on the LAST shard (so we exercise non-default routing when shards.size > 1)
        var widgetShard = shardFor(shards.size() - 1);
        var widget = executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(widgetShard, "alpha", "red"));

        fanoutJob.drainOneRound();
        handlingJob.drainOneRound();

        // THEN - Round 1: widget is on its shard, the chained Note follows the widget's shard.
        assertThat(autoNoteHandler.callCount()).isEqualTo(1);
        assertThat(shardOf(widget)).isEqualTo(widgetShard);

        var notes = noteRepo.findAll();
        assertThat(notes).hasSize(1);
        var createdNote = notes.getFirst();
        assertThat(createdNote.widgetId).isEqualTo(widget.id.getValue().toString());
        assertThat(createdNote.text).isEqualTo("auto-note for widget alpha");
        assertThat(ShardedUUID.from(createdNote.id.getValue()).resolveShardIdentifier())
                .as("note co-located with widget on the same shard")
                .isEqualTo(widgetShard);

        assertThat(auditEntryRepo.findAll()).isEmpty();

        // WHEN
        fanoutJob.drainOneRound();
        handlingJob.drainOneRound();

        // THEN - NoteCreatedEvent dispatched: recorder fires, side-effect handler writes audit
        assertThat(noteAuditHandler.callCount()).isEqualTo(1);
        var observedNoteEvent = noteAuditHandler.received().getFirst();
        assertThat(observedNoteEvent.modelId)
                .isEqualTo(createdNote.id.getValue().toString());
        assertThat(observedNoteEvent.widgetId).isEqualTo(widget.id.getValue().toString());
        assertThat(observedNoteEvent.text).isEqualTo("auto-note for widget alpha");

        // AND - audit entry written, on the same shard as the note
        var entries = auditEntryRepo.findAll();
        assertThat(entries).hasSize(1);
        var entry = entries.getFirst();
        assertThat(entry.noteId).isEqualTo(createdNote.id.getValue().toString());
        assertThat(entry.widgetId).isEqualTo(widget.id.getValue().toString());
        assertThat(ShardedUUID.from(entry.id.getValue()).resolveShardIdentifier())
                .as("audit entry co-located with note on the same shard")
                .isEqualTo(widgetShard);
    }

    // ----- a time limit on each handler call -----

    /**
     * A call that never returns must not hold back its batch: the job stops waiting for it once
     * its limit has passed, records it as a failure exactly as if it had thrown, and saves its
     * batch-mate's success. Before the limit existed this round never returned at all.
     */
    @Test
    void a_call_past_its_limit_is_recorded_failed_and_its_batch_mates_are_saved() throws Exception {
        // GIVEN - two handlers for the same event, so both notifications land in one batch
        var stuck = new StuckWidgetCreatedHandler("stuck-widget-created-handler");
        var quick = new WidgetCreatedEmailHandler();
        var registry =
                eventHandlerRegistry().withHandler(stuck).withHandler(quick).build();
        var handlingJob = limitedJob(registry, Duration.ofSeconds(1)).build();
        var shard = shardFor(0);
        createWidget(shard);
        fanOut(registry);

        try (var log = new JobLog()) {
            // WHEN
            var started = System.nanoTime();
            within(Duration.ofSeconds(10), handlingJob::drainOneRound);
            var took = Duration.ofNanos(System.nanoTime() - started);

            // THEN - the round ended once the limit passed, with the stuck call still running
            assertThat(took).isBetween(Duration.ofMillis(900), Duration.ofSeconds(5));
            assertThat(notificationOf(shard, "widget-created-email-handler").state())
                    .isEqualTo("SUCCEEDED");
            assertThat(quick.callCount()).isEqualTo(1);

            // AND - the stuck call is a failure like a throw: one attempt, retried after the first wait
            var stuckRow = notificationOf(shard, "stuck-widget-created-handler");
            assertThat(stuckRow.state()).isEqualTo("FAILED");
            assertThat(stuckRow.attempts()).isEqualTo(1);
            assertThat(Duration.between(stuckRow.updatedDate(), stuckRow.nextRetryAt()))
                    .isEqualTo(Duration.ofSeconds(30));

            // AND - the job interrupted it, and said so in one line
            await().atMost(Duration.ofSeconds(5)).until(() -> stuck.interrupts() == 1);
            assertThat(log.lines())
                    .containsExactly("WARNING Handler 'stuck-widget-created-handler' timed out after PT1S while"
                            + " processing event " + stuckRow.eventId() + " (attempts=0)");
        } finally {
            stuck.release();
        }
    }

    @Test
    void a_handlers_own_longer_limit_wins_over_the_jobs() throws Exception {
        // GIVEN - slower than the job's limit, within its own
        var patient = new SleepingWidgetCreatedHandler(
                "patient-widget-created-handler", Duration.ofSeconds(2), Optional.of(Duration.ofSeconds(5)));
        var registry = eventHandlerRegistry().withHandler(patient).build();
        var handlingJob = limitedJob(registry, Duration.ofSeconds(1)).build();
        var shard = shardFor(0);
        createWidget(shard);
        fanOut(registry);

        // WHEN
        within(Duration.ofSeconds(10), handlingJob::drainOneRound);

        // THEN
        assertThat(patient.finished()).isEqualTo(1);
        assertThat(notificationOf(shard, "patient-widget-created-handler").state())
                .isEqualTo("SUCCEEDED");
    }

    @Test
    void a_handlers_own_shorter_limit_wins_over_the_jobs() throws Exception {
        // GIVEN - the job's own limit left at its default of a minute
        var strict = new StuckWidgetCreatedHandler(
                "strict-widget-created-handler", Optional.of(Duration.ofSeconds(1)), false);
        var registry = eventHandlerRegistry().withHandler(strict).build();
        var handlingJob = eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .clock(Clock.systemUTC())
                .build();
        var shard = shardFor(0);
        createWidget(shard);
        fanOut(registry);

        try (var log = new JobLog()) {
            // WHEN
            var started = System.nanoTime();
            within(Duration.ofSeconds(10), handlingJob::drainOneRound);
            var took = Duration.ofNanos(System.nanoTime() - started);

            // THEN
            assertThat(took).isBetween(Duration.ofMillis(900), Duration.ofSeconds(5));
            assertThat(notificationOf(shard, "strict-widget-created-handler").state())
                    .isEqualTo("FAILED");
            assertThat(log.lines())
                    .singleElement(org.assertj.core.api.InstanceOfAssertFactories.STRING)
                    .contains("Handler 'strict-widget-created-handler' timed out after PT1S");
        } finally {
            strict.release();
        }
    }

    /**
     * Off means off: the job waits for every call however long it takes - a handler's own limit
     * included - and writes the batch only after the last call returns, as before the limit existed.
     */
    @Test
    void with_the_limit_turned_off_the_job_waits_for_a_stuck_call_as_before() throws Exception {
        // GIVEN - a stuck handler with a limit of its own, and a job limit, both to be ignored
        var stuck = new StuckWidgetCreatedHandler(
                "stuck-widget-created-handler", Optional.of(Duration.ofSeconds(1)), false);
        var quick = new WidgetCreatedEmailHandler();
        var registry =
                eventHandlerRegistry().withHandler(stuck).withHandler(quick).build();
        var handlingJob = limitedJob(registry, Duration.ofSeconds(1))
                .handlerTimeoutEnabled(false)
                .build();
        var shard = shardFor(0);
        createWidget(shard);
        fanOut(registry);

        var runner = Executors.newVirtualThreadPerTaskExecutor();
        try {
            // WHEN
            var round = runner.submit(handlingJob::drainOneRound);

            // THEN - three seconds on, the round still waits, and the quick success is not saved
            assertThatThrownBy(() -> round.get(3, TimeUnit.SECONDS)).isInstanceOf(TimeoutException.class);
            assertThat(quick.callCount()).isEqualTo(1);
            assertThat(notificationOf(shard, "widget-created-email-handler").state())
                    .isEqualTo("PENDING");

            // WHEN - the stuck call is let go
            stuck.release();
            round.get(10, TimeUnit.SECONDS);

            // THEN - both saved, nothing interrupted
            assertThat(countNotifications("SUCCEEDED")).isEqualTo(2);
            assertThat(stuck.interrupts()).isZero();
        } finally {
            stuck.release();
            runner.shutdown();
        }
    }

    /**
     * In the real job loop, a call that even ignores the interrupt cannot stop handling: the job
     * gives up on it, and a later event for another handler is still handled while it waits.
     */
    @Test
    void a_later_event_is_handled_while_a_call_that_ignores_interrupts_is_stuck() throws Exception {
        // GIVEN
        var stuck = new StuckWidgetCreatedHandler("stuck-widget-created-handler", Optional.empty(), true);
        var quick = new WidgetCreatedEmailHandler();
        var registry =
                eventHandlerRegistry().withHandler(stuck).withHandler(quick).build();
        var handlingJob = limitedJob(registry, Duration.ofSeconds(1))
                .pollDelay(Duration.ofMillis(100))
                .build();
        var shard = shardFor(0);
        var shuttingDown = new AtomicBoolean();
        var loop = Thread.ofVirtual().start(() -> handlingJob.execute(stoppingWhen(shuttingDown)));
        try {
            createWidget(shard);
            fanOut(registry);
            await().atMost(Duration.ofSeconds(10)).until(() -> quick.callCount() == 1);

            // WHEN - a later event, with the first stuck call still waiting
            createWidget(shard);
            fanOut(registry);

            // THEN - handled; every stuck call is still running, interrupted but ignoring it
            await().atMost(Duration.ofSeconds(10)).until(() -> quick.callCount() == 2);
            assertThat(stuck.running()).isEqualTo(stuck.calls()).isPositive();
            assertThat(stuck.interrupts()).isPositive();
        } finally {
            shuttingDown.set(true);
            stuck.release();
            loop.join(Duration.ofSeconds(10));
        }
        assertThat(loop.isAlive()).isFalse();
    }

    @Test
    void a_call_past_its_limit_expires_when_its_retry_would_pass_the_retention_window() throws Exception {
        // GIVEN - the first retry, 30 seconds away, would land past a 10 second window
        var stuck = new StuckWidgetCreatedHandler("stuck-widget-created-handler");
        var registry = eventHandlerRegistry().withHandler(stuck).build();
        var handlingJob = limitedJob(registry, Duration.ofMillis(500))
                .retentionWindow(Duration.ofSeconds(10))
                .build();
        createWidget(shardFor(0));
        fanOut(registry);

        try (var log = new JobLog()) {
            // WHEN
            within(Duration.ofSeconds(10), handlingJob::drainOneRound);

            // THEN
            assertThat(countNotifications("EXPIRED")).isEqualTo(1);
            assertThat(log.lines()).hasSize(2);
            assertThat(log.lines().get(0))
                    .startsWith("WARNING Handler 'stuck-widget-created-handler' timed out after PT0.5S");
            assertThat(log.lines().get(1))
                    .startsWith("SEVERE DISCARDED 1 event notification(s) for handler 'stuck-widget-created-handler'");
        } finally {
            stuck.release();
        }
    }

    // ----- stopping the scheduler while a round waits on a handler -----

    /**
     * A stop that runs out of patience interrupts the handling job, and the job returns. That
     * return must leave the thread fit for db-scheduler to record the run's end on it. A leftover
     * interrupt flag closes the connection under that write: db-scheduler logs that it failed, and
     * the row can stay picked (it did on MySQL) until db-scheduler declares it dead, about a minute
     * later.
     */
    @Test
    void a_stop_that_interrupts_the_handling_job_still_releases_its_scheduled_task() throws Exception {
        // GIVEN - a handler stuck until the test ends, a 3 second limit on its call, and a stop
        // that waits 2 seconds, then interrupts and waits 2 more
        var jobName = "stop-interrupts-handling";
        var stuck = new StuckWidgetCreatedHandler("stuck-widget-created-handler", Optional.empty(), true);
        var registry = eventHandlerRegistry().withHandler(stuck).build();
        var handlingJob =
                limitedJob(registry, Duration.ofSeconds(3)).name(jobName).build();
        var shard = shardFor(0);
        var jobsDb = databaseRegistry.primary.get(shard);
        jobsDb.execute("delete from scheduled_tasks where task_name = ?", jobName);
        createWidget(shard);
        fanOut(registry);
        var jobs = JobRegistry.jobRegistry()
                .connectionProvider(databaseRegistry.transactionManager(shard).primaryConnectionProvider)
                .withJob(handlingJob)
                .pollInterval(Duration.ofMillis(200))
                .shutdownMaxWait(Duration.ofSeconds(2))
                .registerShutdownHook(false)
                .build();

        try (var schedulerLog = new JobLog("com.github.kagkarlsson.scheduler")) {
            jobs.start();
            await().atMost(Duration.ofSeconds(10))
                    .pollInterval(Duration.ofMillis(10))
                    .until(() -> stuck.calls() == 1);

            // WHEN - stopped while the round waits on the stuck call
            var started = System.nanoTime();
            within(Duration.ofSeconds(15), () -> {
                jobs.stop();
                return null;
            });
            var took = Duration.ofNanos(System.nanoTime() - started);

            // THEN - the stop had to interrupt the job: it did not return within the first wait
            assertThat(took).isGreaterThanOrEqualTo(Duration.ofSeconds(2));

            // AND - the run's end was recorded: the row is released and its success written
            var row = jobsDb.resultQuery(
                            "select picked, picked_by, last_success from scheduled_tasks where task_name = ?", jobName)
                    .fetchSingle();
            assertThat(row.get(0, Boolean.class)).isFalse();
            assertThat(row.get(1)).isNull();
            assertThat(row.get(2)).isNotNull();
            // AND - db-scheduler did not report failing to record it
            assertThat(schedulerLog.lines()).noneMatch(line -> line.contains("Failed while completing execution"));
        } finally {
            stuck.release();
            jobsDb.execute("delete from scheduled_tasks where task_name = ?", jobName);
        }
    }

    /**
     * The fan-out job, interrupted by a stop the same way: here the round waits on a row lock that
     * another transaction holds on the event, and that transaction lets go only after the stop has
     * interrupted the job.
     */
    @Test
    void a_stop_that_interrupts_the_fanout_job_still_releases_its_scheduled_task() throws Exception {
        // GIVEN - an undelivered event, locked by another transaction, so the fan-out round that
        // marks it delivered waits; and a stop that waits 2 seconds, then interrupts and waits 2 more
        var jobName = "stop-interrupts-fanout";
        var registry = eventHandlerRegistry()
                .withHandler(new WidgetCreatedEmailHandler())
                .build();
        var fanoutJob = eventFanoutJob()
                .name(jobName)
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build();
        var shard = shardFor(0);
        var jobsDb = databaseRegistry.primary.get(shard);
        jobsDb.execute("delete from scheduled_tasks where task_name = ?", jobName);
        createWidget(shard);
        var pool = databaseRegistry.transactionManager(shard).primaryConnectionProvider;
        var jobs = JobRegistry.jobRegistry()
                .connectionProvider(pool)
                .withJob(fanoutJob)
                .pollInterval(Duration.ofMillis(200))
                .shutdownMaxWait(Duration.ofSeconds(2))
                .registerShutdownHook(false)
                .build();
        var blocker = pool.acquire();
        var releaser = Executors.newVirtualThreadPerTaskExecutor();
        try (var schedulerLog = new JobLog("com.github.kagkarlsson.scheduler")) {
            blocker.setAutoCommit(false);
            try (var lock = blocker.createStatement()) {
                lock.executeQuery("select id from eventlog.events where delivered = false for update")
                        .close();
            }
            jobs.start();
            await().atMost(Duration.ofSeconds(10))
                    .pollInterval(Duration.ofMillis(20))
                    .until(() -> Boolean.TRUE.equals(
                            jobsDb.resultQuery("select picked from scheduled_tasks where task_name = ?", jobName)
                                    .fetchOptional(0, Boolean.class)
                                    .orElse(false)));
            Thread.sleep(500); // the round reaches the locked row within milliseconds

            // WHEN - stopped while the round waits on the lock, which is let go after the interrupt
            var started = System.nanoTime();
            releaser.submit(() -> {
                Thread.sleep(3000);
                blocker.rollback();
                return null;
            });
            within(Duration.ofSeconds(15), () -> {
                jobs.stop();
                return null;
            });
            var took = Duration.ofNanos(System.nanoTime() - started);

            // THEN - the stop had to interrupt the job: it did not return within the first wait
            assertThat(took).isGreaterThanOrEqualTo(Duration.ofSeconds(2));

            // AND - the run's end was recorded: the row is released and its success written
            var row = jobsDb.resultQuery(
                            "select picked, picked_by, last_success from scheduled_tasks where task_name = ?", jobName)
                    .fetchSingle();
            assertThat(row.get(0, Boolean.class)).isFalse();
            assertThat(row.get(1)).isNull();
            assertThat(row.get(2)).isNotNull();
            // AND - db-scheduler did not report failing to record it, and the round did its work
            assertThat(schedulerLog.lines()).noneMatch(line -> line.contains("Failed while completing execution"));
            assertThat(countEventsDelivered(true)).isEqualTo(1);
        } finally {
            releaser.shutdownNow();
            blocker.rollback();
            blocker.setAutoCommit(true);
            pool.release(blocker);
            jobsDb.execute("delete from scheduled_tasks where task_name = ?", jobName);
        }
    }

    private EventHandlingJob.Builder limitedJob(EventHandlerRegistry registry, Duration handlerTimeout) {
        return eventHandlingJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .objectMapper(objectMapper)
                .handlerTimeout(handlerTimeout)
                .clock(Clock.systemUTC());
    }

    private void createWidget(ShardIdentifier shard) throws Exception {
        executor.execute(
                () -> "tester", WidgetCreateAction.class, new WidgetCreateAction.Params(shard, "alpha", "red"));
    }

    private void fanOut(EventHandlerRegistry registry) throws Exception {
        eventFanoutJob()
                .databaseRegistry(databaseRegistry)
                .eventHandlerRegistry(registry)
                .clock(Clock.systemUTC())
                .build()
                .drainOneRound();
    }

    /** Runs {@code work}, failing the test instead of hanging when it takes longer than {@code bound}. */
    private static <T> T within(Duration bound, Callable<T> work) throws Exception {
        var runner = Executors.newVirtualThreadPerTaskExecutor();
        try {
            return runner.submit(work).get(bound.toMillis(), TimeUnit.MILLISECONDS);
        } finally {
            runner.shutdown();
        }
    }

    /** What the job loop asks db-scheduler between rounds; stopping when {@code shuttingDown} is set. */
    private static ExecutionContext stoppingWhen(AtomicBoolean shuttingDown) {
        return new ExecutionContext(
                new SchedulerState() {
                    @Override
                    public boolean isShuttingDown() {
                        return shuttingDown.get();
                    }

                    @Override
                    public boolean isStarted() {
                        return true;
                    }

                    @Override
                    public boolean isPaused() {
                        return false;
                    }
                },
                null,
                null,
                null);
    }

    private record NotificationRow(
            String eventId, String state, int attempts, LocalDateTime nextRetryAt, LocalDateTime updatedDate) {}

    /** The one notification row for {@code handlerName} on {@code shard}. */
    private NotificationRow notificationOf(ShardIdentifier shard, String handlerName) {
        var row = databaseRegistry
                .primary
                .get(shard)
                .resultQuery(
                        "select event_id, state, attempts, next_retry_at, updated_date"
                                + " from eventlog.event_notifications where handler_name = ?",
                        handlerName)
                .fetchSingle();
        return new NotificationRow(
                row.get(0, String.class),
                row.get(1, String.class),
                row.get(2, Integer.class),
                row.get(3, LocalDateTime.class),
                row.get(4, LocalDateTime.class));
    }

    /**
     * Every line logged while open - by the handling job unless another logger is named - as
     * "LEVEL message", read through java.util.logging, the SLF4J binding these tests run with.
     */
    private static final class JobLog implements AutoCloseable {
        private final Logger logger;
        private final List<String> lines = new CopyOnWriteArrayList<>();
        private final Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                lines.add(record.getLevel() + " " + record.getMessage());
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };

        JobLog() {
            this(EventHandlingJob.class.getName());
        }

        /** Every line logged under {@code loggerName}, its children included. */
        JobLog(String loggerName) {
            logger = Logger.getLogger(loggerName);
            logger.addHandler(handler);
        }

        List<String> lines() {
            return List.copyOf(lines);
        }

        @Override
        public void close() {
            logger.removeHandler(handler);
        }
    }
}
