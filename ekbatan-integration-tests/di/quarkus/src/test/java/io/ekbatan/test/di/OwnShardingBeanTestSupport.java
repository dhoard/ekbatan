package io.ekbatan.test.di;

import static org.assertj.core.api.Assertions.assertThat;

import io.ekbatan.core.action.ActionExecutor;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.core.shard.ShardIdentifier;
import io.ekbatan.test.di.shared.widget.action.WidgetCreateAction;
import java.sql.SQLException;

/** What both own-bean tests check: the registry and the event rows use {@code own_eventlog}. */
final class OwnShardingBeanTestSupport {

    private OwnShardingBeanTestSupport() {}

    static void eventsGoToOwnEventlog(DatabaseRegistry registry, ActionExecutor executor, String widgetName)
            throws Exception {
        // THEN - the registry names the own bean's schema, not the key's
        assertThat(registry.eventlogSchema).isEqualTo("own_eventlog");

        // WHEN - an action records an event
        executor.execute(() -> "test-user", WidgetCreateAction.class, new WidgetCreateAction.Params(widgetName, "red"));

        // THEN - the event row is in own_eventlog.events, none in eventlog.events
        assertThat(eventRowsFor(registry, "own_eventlog", widgetName)).isEqualTo(1);
        assertThat(eventRowsFor(registry, "eventlog", widgetName)).isZero();
    }

    private static int eventRowsFor(DatabaseRegistry registry, String schema, String widgetName) throws SQLException {
        var pool = registry.transactionManager(ShardIdentifier.of(0, 0)).primaryConnectionProvider;
        var connection = pool.acquire();
        try (var statement =
                connection.prepareStatement("SELECT count(*) FROM " + schema + ".events WHERE payload::text LIKE ?")) {
            statement.setString(1, "%" + widgetName + "%");
            try (var rows = statement.executeQuery()) {
                rows.next();
                return rows.getInt(1);
            }
        } finally {
            pool.release(connection);
        }
    }
}
