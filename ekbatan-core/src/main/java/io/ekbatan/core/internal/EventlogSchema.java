package io.ekbatan.core.internal;

import java.util.regex.Pattern;
import org.jooq.DSLContext;
import org.jooq.conf.MappedSchema;
import org.jooq.conf.RenderMapping;
import org.jooq.conf.SettingsTools;

/**
 * The schema (on MySQL and MariaDB, the database) that holds the event tables,
 * {@code events} and {@code event_notifications}: its default, its rule, and the jOOQ context
 * Ekbatan's own event-table queries run through.
 *
 * <p>Not part of the public API - do not depend on this class from outside the Ekbatan
 * framework modules. Applications set the name with
 * {@link io.ekbatan.core.config.ShardingConfig.Builder#eventlogSchema(String)},
 * {@link io.ekbatan.core.shard.DatabaseRegistry.Builder#withEventlogSchema(String)} or the
 * {@code ekbatan.sharding.eventlog-schema} key.
 */
public final class EventlogSchema {

    /** The name used when none is set. */
    public static final String DEFAULT = "eventlog";

    // PostgreSQL's limit is 63, MySQL's and MariaDB's 64; the smaller one, so one name works on all.
    // Lowercase only: migrations write the name unquoted while Ekbatan's queries quote it, so
    // 'Orders' would be created as 'orders' on PostgreSQL and then not found.
    private static final Pattern RULE = Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    private EventlogSchema() {}

    /**
     * Checks a name against the rule.
     *
     * @param name the name to check; not null.
     * @return {@code name}, unchanged.
     * @throws IllegalArgumentException if the name breaks the rule; the message names the setting
     *     and quotes the value.
     */
    public static String validate(String name) {
        if (!RULE.matcher(name).matches()) {
            throw new IllegalArgumentException(
                    "eventlogSchema must be 1 to 63 lowercase letters, digits or underscores, not starting with"
                            + " a digit; got '" + name + "'");
        }
        return name;
    }

    /**
     * The context to run an event-table query through: {@code context} itself when the name is the
     * default, otherwise a context derived from it that writes {@code eventlogSchema} wherever a
     * query names the {@code eventlog} schema. The derived context keeps the connection, so a query
     * run through it stays in the transaction {@code context} belongs to; the app's own contexts are
     * never changed.
     *
     * @param context the context the query would otherwise run through.
     * @param eventlogSchema the configured name.
     * @return the context to run the query through.
     */
    public static DSLContext context(DSLContext context, String eventlogSchema) {
        if (DEFAULT.equals(eventlogSchema)) {
            return context;
        }
        var settings = SettingsTools.clone(context.settings())
                .withRenderMapping(new RenderMapping()
                        .withSchemata(new MappedSchema().withInput(DEFAULT).withOutput(eventlogSchema)));
        return context.configuration().derive(settings).dsl();
    }
}
