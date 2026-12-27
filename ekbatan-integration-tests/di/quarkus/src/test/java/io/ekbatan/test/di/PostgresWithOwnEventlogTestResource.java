package io.ekbatan.test.di;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Map;

/**
 * {@link PostgresTestResource}, plus a schema {@code own_eventlog} holding copies of the event
 * tables: the schema the own beans in {@link OwnShardingBeans} name.
 */
public class PostgresWithOwnEventlogTestResource extends PostgresTestResource {

    @Override
    public Map<String, String> start() {
        var props = super.start();
        var prefix = "ekbatan.sharding.groups[0].members[0].configs.primaryConfig.";
        try (var connection = DriverManager.getConnection(
                        props.get(prefix + "jdbcUrl"), props.get(prefix + "username"), props.get(prefix + "password"));
                var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA own_eventlog");
            statement.execute("CREATE TABLE own_eventlog.events (LIKE eventlog.events INCLUDING ALL)");
            statement.execute(
                    "CREATE TABLE own_eventlog.event_notifications (LIKE eventlog.event_notifications INCLUDING ALL)");
        } catch (SQLException e) {
            throw new IllegalStateException("Could not create the schema own_eventlog", e);
        }
        return props;
    }
}
