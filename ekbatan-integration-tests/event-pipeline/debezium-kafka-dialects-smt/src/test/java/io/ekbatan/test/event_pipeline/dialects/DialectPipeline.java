package io.ekbatan.test.event_pipeline.dialects;

import static io.ekbatan.core.config.DataSourceConfig.Builder.dataSourceConfig;
import static io.ekbatan.core.persistence.ConnectionProvider.hikariConnectionProvider;
import static io.ekbatan.core.shard.DatabaseRegistry.Builder.databaseRegistry;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import io.ekbatan.core.action.persister.event.single_table_json.SingleTableJsonEventPersister;
import io.ekbatan.core.domain.ModelEvent;
import io.ekbatan.core.persistence.TransactionManager;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.core.shard.ShardIdentifier;
import io.ekbatan.events.streaming.actionevent.protobuf.ActionEvent;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.jooq.SQLDialect;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * Shared scaffolding for the MySQL and MariaDB end-to-end pipelines.
 *
 * <p>Rows are written through the real {@link SingleTableJsonEventPersister}, not hand-rolled
 * SQL. That matters: {@code EventEntityRepository} binds {@code eventlog.events} with three
 * different sets of jOOQ converters depending on the dialect - native {@code UUID} on PostgreSQL
 * and MariaDB, {@code CHAR(36)} plus a converter on MySQL, {@code JSONB} on PostgreSQL, {@code JSON}
 * on MariaDB and text on MySQL for the two JSON columns. Those converters decide exactly what lands
 * on disk, which is what
 * Debezium then reads and the SMT then converts, so bypassing them with a plain INSERT would let
 * the test choose a representation that production never produces.
 *
 * <p>Because that writer binds its table dynamically ({@code DSL.table(DSL.name(...))}), it needs
 * no generated jOOQ classes, so these tests need no per-dialect codegen module.
 */
final class DialectPipeline {

    // Underscored, not hyphenated: the namespace is used as a protobuf package, and protoc's
    // grammar has no hyphen. This value predates that rule and would now be rejected.
    static final String NAMESPACE = "dialect_e2e";
    static final String EVENT_TYPE = "WidgetToggledEvent";
    static final String AWKWARD_EVENT_TYPE = "AwkwardEvent";
    static final String TOPIC_PREFIX = "dbserver1";
    static final String OUTBOX_TOPIC = TOPIC_PREFIX + ".eventlog.events";
    static final String CONTAINER_PLUGIN_DIR = "/kafka/connect/ekbatan-smt-protobuf";
    static final String CONTAINER_DESCRIPTORS_DIR = "/opt/ekbatan-descriptors";

    /** Grants Debezium needs on top of the container's default user. */
    static final String INIT_SQL = """
            GRANT ALL PRIVILEGES ON *.* TO 'test'@'%';
            FLUSH PRIVILEGES;
            """;

    /**
     * MySQL: UUIDs are CHAR(36), the JSON columns are text with a JSON check, so a number keeps its
     * digits (MySQL's JSON type keeps it as a double). Mirrors the published MySQL example.
     */
    static final String MYSQL_DDL = """
            CREATE TABLE eventlog.events (
                id CHAR(36) CHARACTER SET ascii NOT NULL,
                namespace VARCHAR(255) NOT NULL,
                action_id CHAR(36) CHARACTER SET ascii NOT NULL,
                action_name VARCHAR(255) NOT NULL,
                action_params LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL CHECK (JSON_VALID(action_params)),
                started_date DATETIME(6) NOT NULL,
                completion_date DATETIME(6) NOT NULL,
                model_id VARCHAR(255),
                model_type VARCHAR(255),
                event_type VARCHAR(255),
                payload LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin CHECK (JSON_VALID(payload)),
                event_date DATETIME(6) NOT NULL,
                delivered BOOLEAN NOT NULL,
                PRIMARY KEY (id)
            )
            """;

    /** MariaDB: native UUID columns, which is the case the SMT's byte handling exists for. */
    static final String MARIADB_DDL = """
            CREATE TABLE eventlog.events (
                id UUID PRIMARY KEY,
                namespace VARCHAR(255) NOT NULL,
                action_id UUID NOT NULL,
                action_name VARCHAR(255) NOT NULL,
                action_params JSON NOT NULL,
                started_date DATETIME(6) NOT NULL,
                completion_date DATETIME(6) NOT NULL,
                model_id VARCHAR(255),
                model_type VARCHAR(255),
                event_type VARCHAR(255),
                payload JSON,
                event_date DATETIME(6) NOT NULL,
                delivered BOOLEAN NOT NULL
            )
            """;

    private DialectPipeline() {}

    /** Stand-in aggregate. Only its simple name reaches the outbox, via {@link ModelEvent}. */
    static final class Widget {}

    /** A real {@link ModelEvent}, so the persister serialises it exactly as it would in production. */
    static final class WidgetToggledEvent extends ModelEvent<Widget> {
        public final String label;
        public final boolean on;

        WidgetToggledEvent(String modelId, String label, boolean on) {
            super(modelId, Widget.class);
            this.label = label;
            this.on = on;
        }
    }

    /**
     * Numbers a double cannot hold and text with every awkward kind of character - the same values
     * the Rust and Python ports check. Each must reach Kafka as written.
     */
    static final class AwkwardEvent extends ModelEvent<Widget> {
        static final String TEXT = "Persian: \u0633\u0644\u0627\u0645, emoji: \uD83D\uDE42, quotes: \"q\","
                + " backslash: \\, newline: \n, control: \u0001";

        public final BigDecimal trailingZero = new BigDecimal("120.50");
        public final BigDecimal eighteenDecimals = new BigDecimal("0.123456789012345678");
        public final BigDecimal fiftyDecimals = new BigDecimal("3.14159265358979323846264338327950288419716939937510");
        public final BigDecimal sixtyDigits =
                new BigDecimal("123456789012345678901234567890.123456789012345678901234567890");
        public final BigDecimal tiny = new BigDecimal("0.0000001");
        public final BigDecimal negative = new BigDecimal("-0.01");
        public final BigInteger hugeWhole = BigInteger.TWO.pow(70);
        public final long largestLong = Long.MAX_VALUE;
        public final double aDouble = 0.1;
        public final String text = TEXT;

        AwkwardEvent(String modelId) {
            super(modelId, Widget.class);
        }
    }

    /** Action params past a double's digits, so the action_params column is checked as well. */
    record AwkwardParams(BigDecimal eighteenDecimals) {}

    /** Writes one action with the awkward event through the production persister. */
    static void writeAwkwardEvent(DatabaseRegistry registry) {
        var persister = new SingleTableJsonEventPersister(registry, new ObjectMapper());
        var now = Instant.now();
        persister.persistActionEvents(
                NAMESPACE,
                "AwkwardAction",
                now,
                now,
                new AwkwardParams(new BigDecimal("0.123456789012345678")),
                List.of(new AwkwardEvent(UUID.randomUUID().toString())),
                ShardIdentifier.DEFAULT,
                UUID.randomUUID());
    }

    /** The payload descriptors the SMT is configured with: both event types, from one file. */
    static String payloadDescriptorMapping(String descriptorFile) {
        return NAMESPACE + ".proto." + EVENT_TYPE + ":" + descriptorFile + "," + NAMESPACE + ".proto."
                + AWKWARD_EVENT_TYPE + ":" + descriptorFile;
    }

    /**
     * The awkward event as it reached Kafka: protobuf has no decimal type, so each decimal is a
     * string, and protobuf's JSON parser keeps the number's own text - every digit, and Jackson's
     * {@code 1E-7}, which MySQL and MariaDB keep as written.
     */
    static void assertAwkwardEvent(ActionEvent event) throws Exception {
        var file = FileDescriptor.buildFrom(payloadFile(), new FileDescriptor[0]);
        var type = file.findMessageTypeByName(AWKWARD_EVENT_TYPE);
        var payload = DynamicMessage.parseFrom(type, event.getPayload());
        assertThat(payload.getField(type.findFieldByName("trailingZero"))).isEqualTo("120.50");
        assertThat(payload.getField(type.findFieldByName("eighteenDecimals"))).isEqualTo("0.123456789012345678");
        assertThat(payload.getField(type.findFieldByName("fiftyDecimals")))
                .isEqualTo("3.14159265358979323846264338327950288419716939937510");
        assertThat(payload.getField(type.findFieldByName("sixtyDigits")))
                .isEqualTo("123456789012345678901234567890.123456789012345678901234567890");
        assertThat(payload.getField(type.findFieldByName("tiny"))).isEqualTo("1E-7");
        assertThat(payload.getField(type.findFieldByName("negative"))).isEqualTo("-0.01");
        assertThat(payload.getField(type.findFieldByName("hugeWhole"))).isEqualTo("1180591620717411303424");
        assertThat(payload.getField(type.findFieldByName("largestLong"))).isEqualTo(Long.MAX_VALUE);
        assertThat(payload.getField(type.findFieldByName("aDouble"))).isEqualTo(0.1);
        assertThat(payload.getField(type.findFieldByName("text"))).isEqualTo(AwkwardEvent.TEXT);
        var params = JsonMapper.builder()
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .build()
                .readTree(event.getActionParams());
        assertThat(params.get("eighteenDecimals").decimalValue()).isEqualTo(new BigDecimal("0.123456789012345678"));
    }

    static void createOutboxTable(String jdbcUrl, String user, String password, String ddl) throws Exception {
        try (var conn = DriverManager.getConnection(jdbcUrl, user, password);
                var stmt = conn.createStatement()) {
            stmt.execute("CREATE DATABASE IF NOT EXISTS eventlog");
            stmt.execute(ddl);
        }
    }

    static DatabaseRegistry registry(String jdbcUrl, String user, String password, SQLDialect dialect) {
        var config = dataSourceConfig()
                .jdbcUrl(jdbcUrl)
                .username(user)
                .password(password)
                .maximumPoolSize(4)
                .build();
        var provider = hikariConnectionProvider(config);
        return databaseRegistry()
                .withDatabase(new TransactionManager(provider, provider, dialect))
                .build();
    }

    /** Writes one action's worth of events through the production persister. */
    static void writeEvent(DatabaseRegistry registry, String label, boolean on) {
        var persister = new SingleTableJsonEventPersister(registry, new ObjectMapper());
        var now = Instant.now();
        persister.persistActionEvents(
                NAMESPACE,
                "ToggleWidgetAction",
                now,
                now,
                new Params(label, new BigDecimal("120.50")),
                List.of(new WidgetToggledEvent(UUID.randomUUID().toString(), label, on)),
                ShardIdentifier.DEFAULT,
                UUID.randomUUID());
    }

    /**
     * Action params must serialise to a JSON object, so a simple bean rather than a scalar. The
     * amount shows whether a number keeps its digits on the way to Kafka.
     */
    record Params(String label, BigDecimal amount) {}

    /**
     * The per-event-type payload descriptor the SMT needs, built in-process so the module needs no
     * protobuf codegen. Field numbers and names mirror the JSON the persister writes.
     */
    static Path writePayloadDescriptor(Path directory) throws Exception {
        var path = directory.resolve("payload.desc");
        try (var out = Files.newOutputStream(path)) {
            FileDescriptorSet.newBuilder().addFile(payloadFile()).build().writeTo(out);
        }
        return path;
    }

    private static FileDescriptorProto payloadFile() {
        var message = DescriptorProto.newBuilder()
                .setName(EVENT_TYPE)
                .addField(stringField("model_id", 1))
                .addField(stringField("model_name", 2))
                .addField(stringField("label", 3))
                .addField(field("on", 4, FieldDescriptorProto.Type.TYPE_BOOL))
                .build();
        var awkward = DescriptorProto.newBuilder()
                .setName(AWKWARD_EVENT_TYPE)
                .addField(stringField("modelId", 1))
                .addField(stringField("modelName", 2))
                .addField(stringField("trailingZero", 3))
                .addField(stringField("eighteenDecimals", 4))
                .addField(stringField("fiftyDecimals", 5))
                .addField(stringField("sixtyDigits", 6))
                .addField(stringField("tiny", 7))
                .addField(stringField("negative", 8))
                .addField(stringField("hugeWhole", 9))
                .addField(field("largestLong", 10, FieldDescriptorProto.Type.TYPE_INT64))
                .addField(field("aDouble", 11, FieldDescriptorProto.Type.TYPE_DOUBLE))
                .addField(stringField("text", 12))
                .build();
        return FileDescriptorProto.newBuilder()
                .setName("payload.proto")
                // Messages are bound by fully-qualified name, so the package must be
                // <namespace>.proto for the SMT to find this one.
                .setPackage(NAMESPACE + ".proto")
                .setSyntax("proto3")
                .addMessageType(message)
                .addMessageType(awkward)
                .build();
    }

    private static FieldDescriptorProto field(String name, int number, FieldDescriptorProto.Type type) {
        return FieldDescriptorProto.newBuilder()
                .setName(name)
                .setNumber(number)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                .setType(type)
                .build();
    }

    private static FieldDescriptorProto stringField(String name, int number) {
        return FieldDescriptorProto.newBuilder()
                .setName(name)
                .setNumber(number)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                .setType(FieldDescriptorProto.Type.TYPE_STRING)
                .build();
    }

    /** Reads up to {@code count} ActionEvents off the outbox topic, decoding with the real class. */
    static List<ActionEvent> drain(String bootstrapServers, String groupId, int count, Duration timeout)
            throws Exception {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());

        var events = new ArrayList<ActionEvent>();
        var deadline = Instant.now().plus(timeout);
        try (var consumer = new KafkaConsumer<String, byte[]>(props)) {
            consumer.subscribe(List.of(OUTBOX_TOPIC));
            while (Instant.now().isBefore(deadline) && events.size() < count) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    if (record.value() != null) {
                        events.add(ActionEvent.parseFrom(record.value()));
                    }
                }
            }
        }
        return events;
    }
}
