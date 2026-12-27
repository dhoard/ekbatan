package io.ekbatan.micronaut;

import static org.assertj.core.api.Assertions.assertThat;

import io.ekbatan.core.config.DataSourceConfig;
import io.ekbatan.core.config.ShardGroupConfig;
import io.ekbatan.core.config.ShardMemberConfig;
import io.ekbatan.core.config.ShardingConfig;
import io.ekbatan.core.persistence.ConnectionProvider;
import io.ekbatan.core.persistence.TransactionManager;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.core.shard.ShardIdentifier;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Bean;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.env.PropertySource;
import jakarta.inject.Singleton;
import java.util.LinkedHashMap;
import java.util.Map;
import org.jooq.SQLDialect;
import org.junit.jupiter.api.Test;

/**
 * An application's own {@link ShardingConfig} or {@link DatabaseRegistry} bean takes the place of
 * the one this module builds from {@code ekbatan.sharding.*}, and with it the
 * {@code ekbatan.sharding.eventlog-schema} key - the Micronaut twin of the Spring starter's test.
 *
 * <p>A real bean container is started here. Each own bean only exists when its test switches it on
 * through a property, so the other tests in this module never see it. There is no database, so
 * the jobs are not started: like the Spring test, which loads only the core configuration.
 */
class OwnShardingBeansTest {

    private static final String SWITCH = "own-sharding-beans-test";

    private static Map<String, Object> keysNamingOrdersEventlog(String ownBean) {
        var p = new LinkedHashMap<String, Object>();
        p.put("ekbatan.namespace", "test.micronaut");
        p.put("ekbatan.sharding.default-shard.group", "0");
        p.put("ekbatan.sharding.default-shard.member", "0");
        p.put("ekbatan.sharding.groups[0].group", "0");
        p.put("ekbatan.sharding.groups[0].name", "default");
        p.put("ekbatan.sharding.groups[0].members[0].member", "0");
        p.put(
                "ekbatan.sharding.groups[0].members[0].configs.primary-config.jdbc-url",
                "jdbc:postgresql://keys:5432/db");
        p.put("ekbatan.sharding.groups[0].members[0].configs.jobs-config.jdbc-url", "jdbc:postgresql://keys:5432/db");
        p.put("ekbatan.sharding.eventlog-schema", "orders_eventlog");
        p.put(SWITCH, ownBean);
        p.put(NoJobsAtStartup.SWITCH, "true");
        return p;
    }

    private static String eventlogSchemaOfTheRegistry(Map<String, Object> props) {
        try (var ctx = ApplicationContext.builder()
                .propertySources(PropertySource.of("test", props))
                .start()) {
            return ctx.getBean(DatabaseRegistry.class).eventlogSchema;
        }
    }

    @Test
    void without_an_own_bean_the_key_names_the_schema() {
        assertThat(eventlogSchemaOfTheRegistry(keysNamingOrdersEventlog("none")))
                .isEqualTo("orders_eventlog");
    }

    @Test
    void the_apps_own_sharding_config_bean_wins_over_the_key() {
        assertThat(eventlogSchemaOfTheRegistry(keysNamingOrdersEventlog("sharding-config")))
                .isEqualTo("own_eventlog");
    }

    @Test
    void the_apps_own_registry_bean_wins_over_the_key() {
        assertThat(eventlogSchemaOfTheRegistry(keysNamingOrdersEventlog("registry")))
                .isEqualTo("own_eventlog");
    }

    @Factory
    @Requires(property = SWITCH, value = "sharding-config")
    static class OwnShardingConfig {
        @Bean
        @Singleton
        ShardingConfig ownShardingConfig() {
            return ShardingConfig.Builder.shardingConfig()
                    .defaultShard(ShardIdentifier.DEFAULT)
                    .withGroup(ShardGroupConfig.Builder.shardGroupConfig()
                            .group(0)
                            .name("global")
                            .withMember(ShardMemberConfig.Builder.shardMemberConfig()
                                    .member(0)
                                    .primaryConfig(DataSourceConfig.Builder.dataSourceConfig()
                                            .jdbcUrl("jdbc:postgresql://own:5432/db")
                                            .build())
                                    .withConfig(
                                            "jobsConfig",
                                            DataSourceConfig.Builder.dataSourceConfig()
                                                    .jdbcUrl("jdbc:postgresql://own:5432/db")
                                                    .build())
                                    .build())
                            .build())
                    .eventlogSchema("own_eventlog")
                    .build();
        }
    }

    @Factory
    @Requires(property = SWITCH, value = "registry")
    static class OwnDatabaseRegistry {
        @Bean(preDestroy = "close")
        @Singleton
        DatabaseRegistry ownDatabaseRegistry() {
            var provider = ConnectionProvider.hikariConnectionProvider(DataSourceConfig.Builder.dataSourceConfig()
                    .jdbcUrl("jdbc:postgresql://own:5432/db")
                    .build());
            return DatabaseRegistry.Builder.databaseRegistry()
                    .withDatabase(new TransactionManager(provider, provider, SQLDialect.POSTGRES))
                    .withEventlogSchema("own_eventlog")
                    .build();
        }
    }
}
