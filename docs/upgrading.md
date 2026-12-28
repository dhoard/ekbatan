# Upgrading

New to Ekbatan? Skip this page: the rest of the docs describe the current version. This page is for an app
that already runs an older version. It lists what to change when you move to a newer one, newest first.

## From 1.3.2 or earlier

### Handler calls have a time limit

Handler calls used to have no time limit. A handler that sometimes takes more than a minute is now cut off after one: give it its own `timeout()`, or raise `handlerTimeout`, before you upgrade. See [Handler time limit](events/local-event-handler.md#handler-time-limit).

### MySQL event tables: `JSON` columns become text

Ekbatan 1.3.2 and earlier send `action_params` and `payload` through `CAST(? AS JSON)`, which makes MySQL rewrite the JSON even into a text column. Later releases send plain text, which a `JSON` column accepts too. The same goes for [`eventlog.event_notifications`](database/tables/event-notifications.md), which copies both columns from `eventlog.events`. Why the columns are text: [JSON columns on MySQL](database/tables/events.md#json-columns-on-mysql).

MySQL tables made from the docs of 1.3.2 or earlier have `JSON` columns. Update Ekbatan, then change the columns once; the second statement only if you use the local event handler:

```sql
ALTER TABLE eventlog.events
    MODIFY action_params LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL CHECK (JSON_VALID(action_params)),
    MODIFY payload       LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin CHECK (JSON_VALID(payload));
ALTER TABLE eventlog.event_notifications
    MODIFY action_params LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL CHECK (JSON_VALID(action_params)),
    MODIFY payload       LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin CHECK (JSON_VALID(payload));
```

- MySQL copies the table to change it (it refuses `ALGORITHM=INPLACE` here), so writes to the table wait until it finishes.
- Rows already written keep MySQL's version of their JSON, such as `{"amount": 19.99, ..., "newBalance": 120.5}`. Rows written after the change are kept exactly.
- Debezium keeps streaming through the change. From then on it sends the two columns as plain strings instead of `io.debezium.data.Json`, and Ekbatan's Avro and Protobuf transforms accept both.
- Both steps are needed. Ekbatan 1.3.2 and earlier still rewrite the JSON on its way into the text column, and a newer Ekbatan writing into `JSON` columns still gets MySQL's doubles.

## From 1.2.0 or earlier

### Pool durations are ISO-8601

`idle-timeout` and `leak-detection-threshold` used to be milliseconds. `600000` is now `PT10M`, `60000` is `PT1M`, `30000` is `PT30S` and `0` is `PT0S`. The jobs and local-event-handler durations always appeared here in ISO-8601, but a bare number there used to be read quietly as seconds: `10` was `PT10S`. See [Connecting to the database](database/connecting.md).

## From 1.1.x or earlier

### `scheduled_tasks` on MySQL and MariaDB: `TIMESTAMP(6)` becomes `DATETIME(6)`

Ekbatan 1.1.x and earlier documented `TIMESTAMP(6)` columns on MySQL and MariaDB, and wrote the times in the JVM's time zone; 1.2.0 writes them in UTC. To move an existing table:

1. Stop every instance that runs the jobs.
2. Change the columns, in the session time zone your application's connections use: the server's, unless you set `time_zone` in `data-source-properties`. Don't switch the session to UTC for this; on a server outside UTC that shifts every time.

   ```sql
   ALTER TABLE scheduled_tasks
       MODIFY execution_time DATETIME(6) NOT NULL,
       MODIFY last_success DATETIME(6) NULL,
       MODIFY last_failure DATETIME(6) NULL,
       MODIFY last_heartbeat DATETIME(6) NULL;
   ```

3. Only if your JVMs did not run on UTC: the columns now hold their local time, so convert it with their offset from UTC. Here Tokyo's, `+09:00`; for a zone with summer time, use the offset of the times in the table, or the zone's name if the server has its time zone tables loaded.

   ```sql
   UPDATE scheduled_tasks SET
       execution_time = CONVERT_TZ(execution_time, '+09:00', '+00:00'),
       last_success = CONVERT_TZ(last_success, '+09:00', '+00:00'),
       last_failure = CONVERT_TZ(last_failure, '+09:00', '+00:00'),
       last_heartbeat = CONVERT_TZ(last_heartbeat, '+09:00', '+00:00');
   ```

4. Start the instances on the new version.

With JVMs on UTC, a table not changed yet also reads right on 1.2.0, but keeps the `TIMESTAMP` limits described in [Time columns on MySQL and MariaDB](database/tables/scheduled-tasks.md#time-columns-on-mysql-and-mariadb). With JVMs outside UTC, skipping step 3 makes each job's next run come hours early or late.

## From 1.0.0 or earlier

### Avro messages are framed

The SMT previously emitted bare Avro binary with no framing, which `fromByteBuffer` cannot read at all; it fails with `BadHeaderException: Not enough header bytes`. Anyone who worked around that by hand-rolling a `SpecificDatumReader` over a `binaryDecoder` should now delete that code and call `fromByteBuffer`. Messages gain 10 bytes each. Protobuf is unaffected — `parseFrom` always worked. See [How to read the bytes](events/event-streaming.md#how-to-read-the-bytes).

### Envelope timestamps are date types

This is a breaking change to the published wire contract, taken deliberately before `1.0.0` froze it. Avro consumers are unaffected on the wire — a logical type annotates its underlying primitive, so the bytes are unchanged and an old schema still decodes them — but regenerating gives `Instant` where you had `long`. Protobuf consumers **must** regenerate: a message field is length-delimited where an `int64` is a varint, so old and new cannot read each other's bytes. See [Envelope timestamps](events/event-streaming.md#envelope-timestamps).

## From before 1.0.0

### The namespace is dot-separated identifiers

Any non-blank string used to be accepted. A hyphenated namespace now fails at startup. Note that changing it also changes your topic names, and existing outbox rows keep the old value. See [Topic naming](events/event-streaming.md#topic-naming).

### The transform options are dotted

`payloadSchemas`, `actionEventSchema`, `payloadDescriptors` and `actionEventDescriptor` became `payload.schemas`, `action.event.schema`, `payload.descriptors` and `action.event.descriptor`, so every option follows Kafka's own dotted convention. Rename them in your connector configuration; the old spellings are not accepted, and Connect ignores an unrecognised key rather than rejecting it, so a missed rename shows up as the option silently having no effect. See [SMT configuration](events/event-streaming.md#smt-configuration).

### Payload schema keys name the namespace

Keys were previously the bare event type (`WalletCreatedEvent:/path`). Add the namespace and format segment, and move your schema's `namespace` / `package` to `<namespace>.avro` or `<namespace>.proto`. That relocation is worth having on its own: generated payload classes then live in their own package and cannot collide with your application's classes. Note the namespace must be [dot-separated identifiers](events/event-streaming.md#topic-naming) — no hyphens. See [Naming a payload schema](events/event-streaming.md#naming-a-payload-schema).

← Back to [docs index](README.md)
