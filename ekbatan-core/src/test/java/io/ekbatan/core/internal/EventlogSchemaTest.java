package io.ekbatan.core.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import org.jooq.DSLContext;
import org.jooq.Field;
import org.jooq.Query;
import org.jooq.SQLDialect;
import org.jooq.Table;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class EventlogSchemaTest {

    // The same shapes Ekbatan's event-table repositories write: three-part field names, a
    // two-part table name, all naming the eventlog schema.
    private static final Table<?> EVENTS = DSL.table(DSL.name("eventlog", "events"));
    private static final Field<UUID> ID = DSL.field(DSL.name("eventlog", "events", "id"), UUID.class);
    private static final Field<String> NAMESPACE = DSL.field(DSL.name("eventlog", "events", "namespace"), String.class);
    private static final Field<Boolean> DELIVERED =
            DSL.field(DSL.name("eventlog", "events", "delivered"), Boolean.class);
    private static final Field<LocalDateTime> EVENT_DATE =
            DSL.field(DSL.name("eventlog", "events", "event_date"), LocalDateTime.class);
    private static final Table<?> NOTIFS = DSL.table(DSL.name("eventlog", "event_notifications"));
    private static final Field<UUID> NOTIF_ID =
            DSL.field(DSL.name("eventlog", "event_notifications", "id"), UUID.class);
    private static final Field<Integer> ATTEMPTS =
            DSL.field(DSL.name("eventlog", "event_notifications", "attempts"), Integer.class);
    private static final Field<String> STATE =
            DSL.field(DSL.name("eventlog", "event_notifications", "state"), String.class);

    // -- the name's rule ---------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = {"eventlog", "orders_eventlog", "_x", "a", "wallet2_eventlog"})
    void keeps_a_name_that_follows_the_rule(String name) {
        assertThat(EventlogSchema.validate(name)).isEqualTo(name);
    }

    @Test
    void keeps_a_name_of_63_characters() {
        var name = "a".repeat(63);

        assertThat(EventlogSchema.validate(name)).isEqualTo(name);
    }

    @Test
    void refuses_a_name_with_capitals_naming_the_setting_and_quoting_the_value() {
        assertThatThrownBy(() -> EventlogSchema.validate("Orders"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("eventlogSchema must be 1 to 63 lowercase letters, digits or underscores, not starting"
                        + " with a digit; got 'Orders'");
    }

    @ParameterizedTest
    @ValueSource(strings = {"Orders", "orders-log", "1x", "", "orders eventlog", "orders.eventlog", "\"orders\""})
    void refuses_a_name_that_breaks_the_rule(String name) {
        assertThatThrownBy(() -> EventlogSchema.validate(name))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageEndingWith("; got '" + name + "'");
    }

    @Test
    void refuses_a_name_of_64_characters() {
        var name = "a".repeat(64);

        assertThatThrownBy(() -> EventlogSchema.validate(name)).isInstanceOf(IllegalArgumentException.class);
    }

    // -- the context the event-table queries run through -------------------------------------

    @ParameterizedTest
    @EnumSource(
            value = SQLDialect.class,
            names = {"POSTGRES", "MYSQL", "MARIADB"})
    void every_statement_shape_names_the_configured_schema(SQLDialect dialect) {
        // GIVEN
        var context = EventlogSchema.context(DSL.using(dialect), "orders_eventlog");

        // WHEN / THEN
        for (var query : statements(context)) {
            var sql = query.getSQL();
            assertThat(sql).as(sql).contains(quoted(dialect, "orders_eventlog"));
            assertThat(sql).as(sql).doesNotContain(quoted(dialect, "eventlog"));
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = SQLDialect.class,
            names = {"POSTGRES", "MYSQL", "MARIADB"})
    void the_default_name_returns_the_context_itself(SQLDialect dialect) {
        // GIVEN
        var original = DSL.using(dialect);

        // WHEN
        var context = EventlogSchema.context(original, "eventlog");

        // THEN - nothing derived, so the default costs nothing and renders as before
        assertThat(context).isSameAs(original);
        for (var query : statements(context)) {
            assertThat(query.getSQL()).contains(quoted(dialect, "eventlog") + ".");
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = SQLDialect.class,
            names = {"POSTGRES", "MYSQL", "MARIADB"})
    void the_context_it_came_from_and_the_apps_tables_are_untouched(SQLDialect dialect) {
        // GIVEN
        var original = DSL.using(dialect);
        var context = EventlogSchema.context(original, "orders_eventlog");
        var wallets = DSL.table(DSL.name("public", "wallets"));

        // WHEN
        var fromOriginal = original.selectCount().from(EVENTS).getSQL();
        var appQuery = context.selectCount().from(wallets).getSQL();

        // THEN
        assertThat(fromOriginal).contains(quoted(dialect, "eventlog") + ".");
        assertThat(appQuery).contains(quoted(dialect, "public") + "." + quoted(dialect, "wallets"));
        assertThat(context.dialect()).isEqualTo(dialect);
    }

    private static List<Query> statements(DSLContext ctx) {
        var id = UUID.fromString("00000000-0000-0000-0000-000000000001");
        return List.of(
                ctx.insertInto(EVENTS, ID, NAMESPACE, DELIVERED).values(id, "ns", false),
                ctx.insertInto(NOTIFS, NOTIF_ID, STATE).values(id, "PENDING").onConflictDoNothing(),
                ctx.update(EVENTS).set(DELIVERED, true).where(ID.in(id)),
                ctx.update(NOTIFS)
                        .set(STATE, "FAILED")
                        .set(ATTEMPTS, ATTEMPTS.plus(1))
                        .where(NOTIF_ID.in(id)),
                ctx.select(ID, NAMESPACE, DELIVERED)
                        .from(EVENTS)
                        .where(DELIVERED.eq(false))
                        .orderBy(EVENT_DATE)
                        .limit(10),
                ctx.selectCount().from(EVENTS));
    }

    private static String quoted(SQLDialect dialect, String name) {
        return dialect == SQLDialect.POSTGRES ? "\"" + name + "\"" : "`" + name + "`";
    }
}
