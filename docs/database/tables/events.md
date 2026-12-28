# `eventlog.events`

`eventlog.events` is the durable event table used by the default `SingleTableJsonEventPersister`. Domain rows and event rows are committed in the same database transaction, so this table becomes the reliable source that local handlers, CDC connectors, routers, and broker publishers consume after commit.

**Required when:** you use the default `SingleTableJsonEventPersister`. This is the normal Ekbatan setup.

**Writer:** `ActionExecutor`, through `SingleTableJsonEventPersister`.

**Row model:** `io.ekbatan.core.action.persister.event.single_table_json.EventEntity`.

`EventEntity` is an internal row representation, not a domain `Model` or `Entity`. It has no optimistic-lock version and no soft-delete state.

## DDL

PostgreSQL can create the `eventlog` schema in the same migration that creates the table. MariaDB and MySQL create a separate database in `V0000`, because those engines treat schema and database as the same namespace; there it is named after the service, such as `wallet_eventlog` ([The schema's name](#the-schemas-name)). The DDL below uses the default name.

### PostgreSQL

`src/main/resources/db/migration/V0001__eventlog.sql`:

```sql
CREATE SCHEMA IF NOT EXISTS eventlog;

CREATE TABLE eventlog.events (
    id              UUID         PRIMARY KEY,
    namespace       VARCHAR(255) NOT NULL,
    action_id       UUID         NOT NULL,
    action_name     VARCHAR(255) NOT NULL,
    action_params   JSONB        NOT NULL,
    started_date    TIMESTAMP    NOT NULL,
    completion_date TIMESTAMP    NOT NULL,
    model_id        VARCHAR(255),
    model_type      VARCHAR(255),
    event_type      VARCHAR(255),
    payload         JSONB,
    event_date      TIMESTAMP    NOT NULL,
    delivered       BOOLEAN      NOT NULL
);

CREATE INDEX idx_events_action_id ON eventlog.events(action_id);
```

### MariaDB

The connecting user must have permission to create and access the `eventlog` database. The examples grant that permission from the container init script before Flyway runs.

`src/main/resources/db/migration/V0000__create_eventlog_database.sql`:

```sql
CREATE DATABASE IF NOT EXISTS eventlog;
```

`src/main/resources/db/migration/V0001__eventlog.sql`:

```sql
CREATE TABLE eventlog.events (
    id              UUID         PRIMARY KEY,
    namespace       VARCHAR(255) NOT NULL,
    action_id       UUID         NOT NULL,
    action_name     VARCHAR(255) NOT NULL,
    action_params   JSON         NOT NULL,
    started_date    DATETIME(6)  NOT NULL,
    completion_date DATETIME(6)  NOT NULL,
    model_id        VARCHAR(255),
    model_type      VARCHAR(255),
    event_type      VARCHAR(255),
    payload         JSON,
    event_date      DATETIME(6)  NOT NULL,
    delivered       BOOLEAN      NOT NULL
);

CREATE INDEX idx_events_action_id ON eventlog.events(action_id);
```

### MySQL

The connecting user must have permission to create and access the `eventlog` database. The examples grant that permission from the container init script before Flyway runs.

`src/main/resources/db/migration/V0000__create_eventlog_database.sql`:

```sql
CREATE DATABASE IF NOT EXISTS eventlog;
```

`src/main/resources/db/migration/V0001__eventlog.sql`:

```sql
CREATE TABLE eventlog.events (
    id              CHAR(36)     CHARACTER SET ascii NOT NULL,
    namespace       VARCHAR(255) NOT NULL,
    action_id       CHAR(36)     CHARACTER SET ascii NOT NULL,
    action_name     VARCHAR(255) NOT NULL,
    action_params   LONGTEXT     CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL CHECK (JSON_VALID(action_params)),
    started_date    DATETIME(6)  NOT NULL,
    completion_date DATETIME(6)  NOT NULL,
    model_id        VARCHAR(255),
    model_type      VARCHAR(255),
    event_type      VARCHAR(255),
    payload         LONGTEXT     CHARACTER SET utf8mb4 COLLATE utf8mb4_bin CHECK (JSON_VALID(payload)),
    event_date      DATETIME(6)  NOT NULL,
    delivered       BOOLEAN      NOT NULL,
    PRIMARY KEY (id)
);

CREATE INDEX idx_events_action_id ON eventlog.events(action_id);
```

## The schema's name

The tables don't have to live in `eventlog`. Set another name and Ekbatan's own queries on `events` and `event_notifications` use it, on every shard:

```yaml
ekbatan:
  sharding:
    eventlog-schema: orders_eventlog
```

In code: `eventlogSchema("orders_eventlog")` on the `ShardingConfig` builder, or `withEventlogSchema("orders_eventlog")` on the `DatabaseRegistry` builder. A `ShardingConfig` or `DatabaseRegistry` bean of your own replaces the starter's, and the key with it.

- The name is 1 to 63 lowercase letters, digits or underscores, not starting with a digit. Anything else stops startup with a message that names `eventlogSchema`.
- Ekbatan creates nothing. Write the name in your own migrations ([below](#writing-the-name-in-your-migrations)), and choose it before the first one runs.
- Only Ekbatan's queries on its two tables change. Your own queries that name an `eventlog` schema, and jOOQ classes generated from it, still mean `eventlog`.

**On MySQL and MariaDB, give every service on a server its own name.** There `eventlog` is a database of its own beside the app databases, so a separate app database is not enough: two services that keep the default share one `eventlog.events` and one `eventlog.event_notifications`, and each one's jobs pick up the other's rows. `namespace` doesn't keep them apart; the jobs don't read it. Give each service its own name from the start, such as `wallet_eventlog` and `orders_eventlog`, and grant its user that database; the MySQL and MariaDB examples use `wallet_eventlog`. On PostgreSQL the `eventlog` schema lives inside each app's own database, so apps with databases of their own are already apart; apps that share one database each need a name of their own.

### Writing the name in your migrations

Write the name wherever the migrations above say `eventlog`:

```sql
CREATE SCHEMA IF NOT EXISTS orders_eventlog;

CREATE TABLE orders_eventlog.events (
    -- the columns above
);

CREATE INDEX idx_events_action_id ON orders_eventlog.events(action_id);
```

On MySQL and MariaDB, `V0000__create_eventlog_database.sql` creates the database (`CREATE DATABASE IF NOT EXISTS orders_eventlog;`) and the init script grants on `orders_eventlog.*`. The same goes for [`event_notifications`](event-notifications.md) and its indexes, and for the Debezium include lists ([Streaming via Debezium](../../events/event-streaming.md)).

### Renaming it later

Choose the name before your first migration; changing the setting doesn't move tables that already exist. To rename later, stop every running copy of the app, then ship one release with a new migration of your own that moves the two tables, together with the new name in the config. A migration rather than SQL run by hand, so a database your migrations build later (a new environment, CI, tests) ends up the same. On PostgreSQL:

```sql
CREATE SCHEMA IF NOT EXISTS orders_eventlog;
ALTER TABLE eventlog.events SET SCHEMA orders_eventlog;
ALTER TABLE eventlog.event_notifications SET SCHEMA orders_eventlog;
```

On MySQL and MariaDB, after granting the app's user the new database:

```sql
CREATE DATABASE IF NOT EXISTS orders_eventlog;
RENAME TABLE eventlog.events TO orders_eventlog.events,
             eventlog.event_notifications TO orders_eventlog.event_notifications;
```

Their indexes move with them. MySQL can't roll back DDL, so if the rename fails, the new database already exists and Flyway records the migration as failed: fix the cause, run Flyway's `repair`, and migrate again (`IF NOT EXISTS` lets that second run past the database). Debezium's include lists and topic names follow the schema: `<prefix>.eventlog.events` becomes `<prefix>.orders_eventlog.events`.

## Columns

| Column | Nullable | Meaning |
|---|---:|---|
| `id` | No | Primary key of this event row. For cross-shard actions, each shard receives rows with the same event ids so every shard has a self-contained action/event picture. |
| `namespace` | No | Logical producer namespace configured on `ActionExecutor`. Use it to distinguish services or bounded contexts when several applications emit events. |
| `action_id` | No | One UUID per action execution. If one action emits multiple events, all rows from that action share the same `action_id`. |
| `action_name` | No | Simple class name of the producing action, such as `WalletDepositMoneyAction`. |
| `action_params` | No | The action params object serialized as JSON. This lets consumers understand the command that produced the event without joining to application tables. |
| `started_date` | No | UTC instant when the action's `perform()` phase began. |
| `completion_date` | No | UTC instant when the action's persist phase completed. |
| `model_id` | Yes | Identifier of the affected model. `NULL` only on sentinel rows for actions that emitted no model event. |
| `model_type` | Yes | Simple class name of the affected model, such as `Wallet`. `NULL` only on sentinel rows. |
| `event_type` | Yes | Simple class name of the event class, such as `WalletMoneyDepositedEvent`. `NULL` on sentinel rows. The default persister rejects ambiguous event simple-name collisions inside one process. |
| `payload` | Yes | Event payload serialized as JSON. `NULL` on sentinel rows. |
| `event_date` | No | UTC instant when the event was logically produced, normally aligned with the action completion time. |
| `delivered` | No | Starts as `FALSE` on every insert. The local-event-handler fan-out job flips it to `TRUE` after it materializes handler notifications. CDC-only deployments can ignore it. |

## Sentinel rows

If an action emits zero events, Ekbatan still writes one sentinel row with `model_id`, `model_type`, `event_type`, and `payload` set to `NULL`. This preserves the fact that the action happened. Event consumers should skip sentinel rows by checking `event_type IS NULL`; Ekbatan's Debezium SMTs already do that.

## Indexes

| Index | Purpose |
|---|---|
| `idx_events_action_id` on `(action_id)` | Lets tests, diagnostics, and consumers find all rows created by one action execution. |

The local event handler adds one extra fan-out index on this table. That index is documented with [`eventlog.event_notifications`](event-notifications.md) because it is only needed when local event handling is installed.

**Nothing deletes old rows.** The table grows with every action. Removing delivered rows you no longer need is up to you.

## Dialect types

| Logical column group | PostgreSQL | MariaDB | MySQL |
|---|---|---|---|
| `id`, `action_id` | `UUID` | `UUID` | `CHAR(36) CHARACTER SET ascii` |
| `action_params`, `payload` | `JSONB` | `JSON` | `LONGTEXT` with a JSON check ([why](#json-columns-on-mysql)) |
| `started_date`, `completion_date`, `event_date` | `TIMESTAMP` | `DATETIME(6)` | `DATETIME(6)` |
| Text columns | `VARCHAR(255)` | `VARCHAR(255)` | `VARCHAR(255)` |
| `delivered` | `BOOLEAN` | `BOOLEAN` | `BOOLEAN` |

## Numbers are kept exactly

Every number in `payload` and `action_params` is read back as it was written. A `BigDecimal` keeps all its digits and its trailing zeros (`120.50` stays `120.50`, not `120.5`), and a `BigInteger` or `long` keeps every digit. Ekbatan's JSON converters read a number with a fraction as a `BigDecimal`, never as a double, so this holds on every database, for the [local event handler](../../events/local-event-handler.md#numbers-reach-the-handler-exactly) and for [streaming](../../events/event-streaming.md#numbers-arrive-exactly).

The values are the same on all three databases. The stored text is each database's own:

| Database | Stored text |
|---|---|
| PostgreSQL (`JSONB`) | Keys sorted, spaces added, and an exponent written out: `1E-7` as `0.0000001`, `1E+3` as `1000`. |
| MariaDB (`JSON`) | A space added after each `:` and `,`. Numbers and text as written. |
| MySQL (text with a JSON check) | Byte for byte as written. |

Known limits:

- PostgreSQL's `JSONB` refuses the character `\u0000` in any text ("unsupported Unicode escape sequence").
- Jackson refuses to read a number longer than 1,000 characters. Such an event fails loudly; it never loses digits.
- A `double` holds about 17 digits; that is the type, not Ekbatan. And `-0.0` in a `double` field comes back as `0.0`, because a `BigDecimal` has no negative zero.

## JSON columns on MySQL

On MySQL, `action_params` and `payload` are text with a check that the text is JSON:

```sql
action_params   LONGTEXT     CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL CHECK (JSON_VALID(action_params)),
payload         LONGTEXT     CHARACTER SET utf8mb4 COLLATE utf8mb4_bin CHECK (JSON_VALID(payload)),
```

Not MySQL's `JSON` type. That type takes the JSON apart and keeps every number with a fraction as a double: `120.50` comes back as `120.5`, digits beyond about 17 are lost, and the keys come back in MySQL's own order. Debezium reads the double, and sends a number of 10,000,000 or more, or below 0.001, as the double's full expansion: a payload's `12345678.91` reaches Kafka as `12345678.9100000001490116119384765625`.

The text column keeps the JSON exactly as Ekbatan wrote it, so Debezium sends it the same way. The check still refuses text that is not JSON. `utf8mb4` keeps any text, as the `JSON` type did; a plain `LONGTEXT` takes the database's default character set, and on a `latin1` database it refused Persian text. This is the column MariaDB itself creates for `JSON`. On MySQL 8.4 it was also faster than `JSON`: with 200,000 event rows, writes took about 20% less time, reads about a third of the time, and the table was 10% smaller.

Upgrading a MySQL table with `JSON` columns from 1.3.2 or earlier: see [Upgrading](../../upgrading.md#mysql-event-tables-json-columns-become-text).

## See also

- [Framework tables](../tables.md) — table map and optionality matrix.
- [The outbox: atomic state + events](../../concepts/outbox.md) — why this table exists.
- [Streaming via Debezium](../../events/event-streaming.md) — reading committed event rows with CDC.
- [Local event handler](../../events/local-event-handler.md) — fan-out from event rows into local handler notifications.
