package io.ekbatan.core.action.persister.event.single_table_json;

import static io.ekbatan.core.shard.DatabaseRegistry.Builder.databaseRegistry;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.ekbatan.core.domain.ModelEvent;
import io.ekbatan.core.persistence.TransactionManager;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.core.shard.ShardIdentifier;
import io.ekbatan.core.test.event.AwkwardEvent;
import io.ekbatan.core.test.event.TestActionParams;
import io.ekbatan.core.test.event.TestModelEvent;
import io.ekbatan.core.test.event.TestStatusChangedEvent;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.jooq.SQLDialect;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

public abstract class BaseSingleTableJsonEventPersisterTest {

    protected final TransactionManager transactionManager;
    protected final DatabaseRegistry databaseRegistry;

    public BaseSingleTableJsonEventPersisterTest(TransactionManager transactionManager) {
        this.transactionManager = transactionManager;
        this.databaseRegistry =
                databaseRegistry().withDatabase(transactionManager).build();
    }

    private SingleTableJsonEventPersister createPersister(ObjectMapper objectMapper) {
        return new SingleTableJsonEventPersister(databaseRegistry, objectMapper);
    }

    private EventEntityRepository createRepo() {
        return new EventEntityRepository(databaseRegistry);
    }

    protected List<EventEntity> persistAndFetchEvents(
            ObjectMapper objectMapper,
            String namespace,
            String actionName,
            Instant startedDate,
            Instant completionDate,
            Object actionParams,
            List<ModelEvent<?>> modelEvents) {
        var persister = createPersister(objectMapper);
        var repo = createRepo();
        var existingIds =
                repo.findAll(ShardIdentifier.DEFAULT).stream().map(e -> e.id).toList();

        persister.persistActionEvents(
                namespace,
                actionName,
                startedDate,
                completionDate,
                actionParams,
                modelEvents,
                ShardIdentifier.DEFAULT,
                UUID.randomUUID());

        return repo.findAll(ShardIdentifier.DEFAULT).stream()
                .filter(e -> !existingIds.contains(e.id))
                .toList();
    }

    @Test
    void should_persist_single_event_with_denormalized_action_context() {
        // GIVEN
        var objectMapper = new ObjectMapper();
        var startedDate = Instant.parse("2025-01-15T10:00:00Z");
        var completionDate = Instant.parse("2025-01-15T10:00:01Z");
        var modelId = UUID.randomUUID().toString();
        var referenceId = UUID.randomUUID();

        var event = new TestModelEvent(
                modelId,
                "wallet created",
                Instant.now(),
                42,
                new BigDecimal("199.99"),
                referenceId,
                true,
                List.of("vip"));

        // WHEN
        var events = persistAndFetchEvents(
                objectMapper,
                "com.example.finance",
                "CreateWalletAction",
                startedDate,
                completionDate,
                new TestActionParams("create", 5),
                List.of(event));

        // THEN
        assertThat(events).hasSize(1);
        var persisted = events.getFirst();

        assertThat(persisted.id).isNotNull();
        assertThat(persisted.namespace).isEqualTo("com.example.finance");
        assertThat(persisted.actionName).isEqualTo("CreateWalletAction");
        assertThat(persisted.startedDate).isEqualTo(startedDate);
        assertThat(persisted.completionDate).isEqualTo(completionDate);
        assertThatJson(persisted.actionParams).isEqualTo("""
                {"action":"create","priority":5}""");

        assertThat(persisted.modelId).isEqualTo(modelId);
        assertThat(persisted.modelType).isEqualTo("Object");
        assertThat(persisted.eventType).isEqualTo("TestModelEvent");
        assertThat(persisted.eventDate).isEqualTo(completionDate);
        assertThatJson(persisted.payload).node("description").isEqualTo("wallet created");
    }

    /** Action params with a fraction, as a deposit's are. */
    public record DepositParams(String walletId, BigDecimal amount) {}

    /**
     * A JSON column text as the database keeps it, read without Ekbatan's converters (which read a
     * number through a double on PostgreSQL and MariaDB).
     */
    protected String storedJsonText(String column, UUID id) {
        final var db = databaseRegistry.primary.get(ShardIdentifier.DEFAULT);
        final var sql = transactionManager.dialect.family() == SQLDialect.POSTGRES
                ? "select " + column + "::text from eventlog.events where id = cast(? as uuid)"
                : "select " + column + " from eventlog.events where id = ?";
        return db.resultQuery(sql, id.toString()).fetchOne(0, String.class);
    }

    @Test
    void should_keep_a_decimals_digits_in_the_stored_json() throws Exception {
        // GIVEN - a deposit of 19.99 that leaves 120.50; MySQL's JSON type would keep both as doubles
        var objectMapper = new ObjectMapper();
        var event = new TestModelEvent(
                UUID.randomUUID().toString(),
                "deposit",
                Instant.parse("2025-01-15T10:00:00Z"),
                1,
                new BigDecimal("120.50"),
                UUID.randomUUID(),
                true,
                List.of());

        // WHEN
        var persisted = persistAndFetchEvents(
                        objectMapper,
                        "com.example.finance",
                        "DepositAction",
                        Instant.now(),
                        Instant.now(),
                        new DepositParams("w-1", new BigDecimal("19.99")),
                        List.of(event))
                .getFirst();

        // THEN - read as the database keeps it: every database keeps the digits as written
        var exact = JsonMapper.builder()
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .build();
        var payload = exact.readTree(storedJsonText("payload", persisted.id));
        var params = exact.readTree(storedJsonText("action_params", persisted.id));
        assertThat(payload.get("amount").decimalValue()).isEqualTo(new BigDecimal("120.50"));
        assertThat(params.get("amount").decimalValue()).isEqualTo(new BigDecimal("19.99"));
    }

    /**
     * The awkward event, as payload and as action params: numbers a double cannot hold and text with
     * every awkward kind of character. Read back through the repository - Ekbatan's own converters -
     * and from the database's own text, each value is exactly what was written.
     */
    @Test
    void should_keep_the_awkward_events_values_exactly() throws Exception {
        // GIVEN
        var objectMapper = new ObjectMapper();
        var event = new AwkwardEvent(UUID.randomUUID().toString());
        var params = new AwkwardEvent("params");
        var written = objectMapper.writeValueAsString(objectMapper.valueToTree(event));

        // WHEN
        var persisted = persistAndFetchEvents(
                        objectMapper,
                        "com.example.finance",
                        "AwkwardAction",
                        Instant.now(),
                        Instant.now(),
                        params,
                        List.of(event))
                .getFirst();

        // THEN - through Ekbatan's converters
        assertThat(objectMapper
                        .treeToValue(persisted.payload, AwkwardEvent.class)
                        .values())
                .isEqualTo(event.values());
        assertThat(objectMapper
                        .treeToValue(persisted.actionParams, AwkwardEvent.class)
                        .values())
                .isEqualTo(params.values());

        // AND - from the text the database keeps
        var stored = storedJsonText("payload", persisted.id);
        var exact = JsonMapper.builder()
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .build();
        assertThat(exact.treeToValue(exact.readTree(stored), AwkwardEvent.class).values())
                .isEqualTo(event.values());
        assertStoredAwkwardText(transactionManager.dialect.family(), written, stored);
    }

    /**
     * What each database does to the text, as opposed to the values: MySQL keeps it byte for byte;
     * MariaDB adds a space after each colon and comma; PostgreSQL's jsonb sorts the keys, adds spaces
     * and writes {@code 1E-7} as {@code 0.0000001} - the same value, so the trees still match.
     */
    private static void assertStoredAwkwardText(SQLDialect family, String written, String stored) {
        var exact = JsonMapper.builder()
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .build();
        assertThat(exact.readTree(stored)).isEqualTo(exact.readTree(written));
        switch (family) {
            case MYSQL -> assertThat(stored).isEqualTo(written);
            case MARIADB -> {
                assertThat(stored).isNotEqualTo(written);
                assertThat(withoutSpacesOutsideStrings(stored)).isEqualTo(written);
            }
            case POSTGRES ->
                assertThat(stored)
                        .startsWith("{\"text\": ")
                        .contains("\"tiny\": 0.0000001,")
                        .contains("\"trailingZero\": 120.50,");
            default -> throw new IllegalStateException("no expectation for " + family);
        }
    }

    /** JSON text with the whitespace between tokens removed; text inside strings is left alone. */
    private static String withoutSpacesOutsideStrings(String json) {
        var out = new StringBuilder(json.length());
        var inString = false;
        var escaped = false;
        for (var c : json.toCharArray()) {
            if (inString) {
                out.append(c);
                if (escaped) {
                    escaped = false;
                } else if (c == '\\') {
                    escaped = true;
                } else if (c == '"') {
                    inString = false;
                }
            } else if (c == '"') {
                inString = true;
                out.append(c);
            } else if (!Character.isWhitespace(c)) {
                out.append(c);
            }
        }
        return out.toString();
    }

    @Test
    void should_persist_multiple_events_with_shared_action_context() {
        // GIVEN
        var objectMapper = new ObjectMapper();
        var modelId1 = UUID.randomUUID().toString();
        var modelId2 = UUID.randomUUID().toString();
        var referenceId = UUID.randomUUID();
        var eventTime = Instant.parse("2025-03-10T08:00:00Z");

        var events = List.<ModelEvent<?>>of(
                new TestModelEvent(
                        modelId1, "event one", eventTime, 1, new BigDecimal("10.00"), referenceId, true, List.of("a")),
                new TestModelEvent(
                        modelId2,
                        "event two",
                        eventTime,
                        2,
                        new BigDecimal("20.00"),
                        referenceId,
                        false,
                        List.of("b", "c")));

        // WHEN
        var persisted = persistAndFetchEvents(
                objectMapper,
                "com.example.finance",
                "BatchAction",
                Instant.now(),
                Instant.now(),
                new TestActionParams("batch", 3),
                events);

        // THEN
        assertThat(persisted).hasSize(2);

        // All share the same action context
        var actionIds = persisted.stream().map(e -> e.actionId).distinct().toList();
        assertThat(actionIds).hasSize(1);
        assertThat(persisted).allSatisfy(e -> {
            assertThat(e.namespace).isEqualTo("com.example.finance");
            assertThat(e.actionName).isEqualTo("BatchAction");
            assertThat(e.eventType).isEqualTo("TestModelEvent");
        });

        // Each has distinct id
        var ids = persisted.stream().map(e -> e.id).distinct().toList();
        assertThat(ids).hasSize(2);
    }

    @Test
    void should_persist_sentinel_row_for_zero_events() {
        // GIVEN
        var objectMapper = new ObjectMapper();
        var startedDate = Instant.parse("2025-06-01T12:00:00Z");
        var completionDate = Instant.parse("2025-06-01T12:00:01Z");

        // WHEN
        var persisted = persistAndFetchEvents(
                objectMapper,
                "com.example.finance",
                "NoOpAction",
                startedDate,
                completionDate,
                new TestActionParams("noop", 0),
                List.of());

        // THEN - sentinel row with null event fields
        assertThat(persisted).hasSize(1);
        var sentinel = persisted.getFirst();

        assertThat(sentinel.namespace).isEqualTo("com.example.finance");
        assertThat(sentinel.actionName).isEqualTo("NoOpAction");
        assertThat(sentinel.startedDate).isEqualTo(startedDate);
        assertThat(sentinel.completionDate).isEqualTo(completionDate);
        assertThatJson(sentinel.actionParams).isEqualTo("""
                {"action":"noop","priority":0}""");

        assertThat(sentinel.modelId).isNull();
        assertThat(sentinel.modelType).isNull();
        assertThat(sentinel.eventType).isNull();
        assertThat(sentinel.payload).isNull();
    }

    @Test
    void should_persist_mixed_event_types() {
        // GIVEN
        var objectMapper = new ObjectMapper();
        var modelId = UUID.randomUUID().toString();
        var referenceId = UUID.randomUUID();
        var eventTime = Instant.parse("2025-04-20T14:00:00Z");

        var events = List.<ModelEvent<?>>of(
                new TestModelEvent(modelId, "created", eventTime, 1, BigDecimal.ONE, referenceId, true, List.of()),
                new TestStatusChangedEvent(modelId, "ACTIVE", "SUSPENDED"));

        // WHEN
        var persisted = persistAndFetchEvents(
                objectMapper,
                "com.example.finance",
                "MixedAction",
                Instant.now(),
                Instant.now(),
                new TestActionParams("mixed", 2),
                events);

        // THEN
        assertThat(persisted).hasSize(2);

        var byType = persisted.stream().collect(java.util.stream.Collectors.toMap(e -> e.eventType, e -> e));

        var testModelEvent = byType.get("TestModelEvent");
        assertThat(testModelEvent).isNotNull();
        assertThat(testModelEvent.modelId).isEqualTo(modelId);
        assertThatJson(testModelEvent.payload).node("description").isEqualTo("created");

        var statusChangedEvent = byType.get("TestStatusChangedEvent");
        assertThat(statusChangedEvent).isNotNull();
        assertThat(statusChangedEvent.modelId).isEqualTo(modelId);
        assertThatJson(statusChangedEvent.payload)
                .and(a -> a.node("oldStatus").isEqualTo("ACTIVE"), a -> a.node("newStatus")
                        .isEqualTo("SUSPENDED"));
    }

    @Test
    void should_reject_different_event_classes_with_same_simple_name() {
        var persister = createPersister(new ObjectMapper());

        assertThatThrownBy(() -> persister.persistActionEvents(
                        "com.example.finance",
                        "CollisionAction",
                        Instant.now(),
                        Instant.now(),
                        new TestActionParams("collision", 1),
                        List.of(new FirstNamespace.CollidingEvent(), new SecondNamespace.CollidingEvent()),
                        ShardIdentifier.DEFAULT,
                        UUID.randomUUID()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Event type simple name collision: CollidingEvent")
                .hasMessageContaining(FirstNamespace.CollidingEvent.class.getName())
                .hasMessageContaining(SecondNamespace.CollidingEvent.class.getName());
    }

    @Test
    void should_persist_namespace_on_every_row() {
        // GIVEN
        var objectMapper = new ObjectMapper();
        var referenceId = UUID.randomUUID();
        var eventTime = Instant.now();

        var events = List.<ModelEvent<?>>of(
                new TestModelEvent(
                        UUID.randomUUID().toString(),
                        "e1",
                        eventTime,
                        1,
                        BigDecimal.ZERO,
                        referenceId,
                        true,
                        List.of()),
                new TestModelEvent(
                        UUID.randomUUID().toString(),
                        "e2",
                        eventTime,
                        2,
                        BigDecimal.ZERO,
                        referenceId,
                        true,
                        List.of()));

        // WHEN
        var persisted = persistAndFetchEvents(
                objectMapper,
                "com.example.payments",
                "MultiAction",
                Instant.now(),
                Instant.now(),
                new TestActionParams("multi", 0),
                events);

        // THEN
        assertThat(persisted).hasSize(2);
        assertThat(persisted).allSatisfy(e -> assertThat(e.namespace).isEqualTo("com.example.payments"));
    }

    @Test
    void should_find_events_by_action_id() {
        // GIVEN
        var objectMapper = new ObjectMapper();
        var repo = createRepo();
        var persister = createPersister(objectMapper);
        var referenceId = UUID.randomUUID();
        var actionEventId = UUID.randomUUID();

        var event = new TestModelEvent(
                UUID.randomUUID().toString(),
                "findable",
                Instant.now(),
                1,
                BigDecimal.ONE,
                referenceId,
                true,
                List.of());

        persister.persistActionEvents(
                "com.example.finance",
                "FindAction",
                Instant.now(),
                Instant.now(),
                new TestActionParams("find", 1),
                List.of(event),
                ShardIdentifier.DEFAULT,
                actionEventId);

        // WHEN
        var found = repo.findByActionId(actionEventId, ShardIdentifier.DEFAULT);

        // THEN
        assertThat(found).hasSize(1);
        assertThat(found.getFirst().actionId).isEqualTo(actionEventId);
        assertThat(found.getFirst().actionName).isEqualTo("FindAction");
        assertThatJson(found.getFirst().payload).node("description").isEqualTo("findable");
    }

    @Test
    void should_reject_null_action_params() {
        assertRejectsInvalidActionParams(null);
    }

    @Test
    void should_reject_scalar_action_params() {
        assertRejectsInvalidActionParams("not-an-object");
    }

    @Test
    void should_reject_list_action_params() {
        assertRejectsInvalidActionParams(List.of("not", "an", "object"));
    }

    @Test
    void should_reject_an_event_that_does_not_serialize_to_a_json_object() {
        // Same rule as the action params, and until now not the same error: the payload was handed
        // to an ObjectNode parameter with the cast supplied silently by generic inference, so this
        // surfaced as a bare ClassCastException naming Jackson node classes.
        var persister = createPersister(new ObjectMapper());

        assertThatThrownBy(() -> persister.persistActionEvents(
                        "com.example.finance",
                        "ScalarPayloadAction",
                        Instant.now(),
                        Instant.now(),
                        new TestActionParams("deposit", 1),
                        List.of(new ScalarPayloadEvent()),
                        ShardIdentifier.DEFAULT,
                        UUID.randomUUID()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("event must serialize to a JSON object");
    }

    /** An event rendered as a bare string by {@code @JsonValue} - the realistic way in. */
    static final class ScalarPayloadEvent extends ModelEvent<Object> {

        ScalarPayloadEvent() {
            super("model-1", Object.class);
        }

        @com.fasterxml.jackson.annotation.JsonValue
        public String asText() {
            return "not-an-object";
        }
    }

    private void assertRejectsInvalidActionParams(Object actionParams) {
        var persister = createPersister(new ObjectMapper());

        assertThatThrownBy(() -> persister.persistActionEvents(
                        "com.example.finance",
                        "InvalidParamsAction",
                        Instant.now(),
                        Instant.now(),
                        actionParams,
                        List.of(),
                        ShardIdentifier.DEFAULT,
                        UUID.randomUUID()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("actionParams must serialize to a JSON object");
    }

    static final class FirstNamespace {
        static final class CollidingEvent extends ModelEvent<Object> {
            CollidingEvent() {
                super("first-id", Object.class);
            }
        }
    }

    static final class SecondNamespace {
        static final class CollidingEvent extends ModelEvent<Object> {
            CollidingEvent() {
                super("second-id", Object.class);
            }
        }
    }
}
