package io.ekbatan.distributedjobs.internal;

import java.util.regex.Pattern;

/**
 * The schema (on MySQL and MariaDB, the database) that holds the jobs table, db-scheduler's
 * {@code scheduled_tasks}: its rule, and the table name db-scheduler is given.
 *
 * <p>Not part of the public API - do not depend on this class from outside the Ekbatan framework
 * modules. Applications set the name with
 * {@link io.ekbatan.distributedjobs.config.JobsConfig.Builder#schema(String)},
 * {@link io.ekbatan.distributedjobs.JobRegistry.Builder#schema(String)} or the
 * {@code ekbatan.jobs.schema} key.
 */
public final class JobsSchema {

    /** db-scheduler's table name, used as it is when no schema is set. */
    public static final String TABLE = "scheduled_tasks";

    // The event tables' rule (ekbatan.sharding.eventlog-schema): PostgreSQL's limit is 63, MySQL's
    // and MariaDB's 64, so the smaller one; lowercase only, so a name written unquoted in a
    // migration is the name the queries use.
    private static final Pattern RULE = Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    private JobsSchema() {}

    /**
     * Checks a name against the rule.
     *
     * @param name the name to check; not null.
     * @return {@code name}, unchanged.
     * @throws IllegalArgumentException if the name breaks the rule; the message quotes the value.
     */
    public static String validate(String name) {
        if (!RULE.matcher(name).matches()) {
            throw new IllegalArgumentException(
                    "schema must be 1 to 63 lowercase letters, digits or underscores, not starting with a digit;"
                            + " got '" + name + "'");
        }
        return name;
    }

    /**
     * The table name db-scheduler is given.
     *
     * @param schema the configured schema, or {@code null} for none.
     * @return {@code scheduled_tasks} when {@code schema} is null - wherever the jobs connection's
     *     default schema points, as before the setting existed - otherwise
     *     {@code <schema>.scheduled_tasks}.
     */
    public static String tableName(String schema) {
        return schema == null ? TABLE : validate(schema) + "." + TABLE;
    }
}
