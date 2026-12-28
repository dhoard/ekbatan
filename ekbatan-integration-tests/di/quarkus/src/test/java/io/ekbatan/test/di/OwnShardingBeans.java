package io.ekbatan.test.di;

import io.ekbatan.core.config.DataSourceConfig;
import io.ekbatan.core.config.ShardGroupConfig;
import io.ekbatan.core.config.ShardMemberConfig;
import io.ekbatan.core.config.ShardingConfig;
import io.ekbatan.core.persistence.ConnectionProvider;
import io.ekbatan.core.persistence.TransactionManager;
import io.ekbatan.core.shard.DatabaseRegistry;
import io.ekbatan.core.shard.ShardIdentifier;
import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jooq.SQLDialect;

/**
 * An application's own {@link ShardingConfig} and {@link DatabaseRegistry} beans, each naming the
 * schema {@code own_eventlog}. Each exists only in the test that switches it on through the build
 * property {@value #SWITCH} (see {@link OwnShardingConfigBeanTest} and
 * {@link OwnDatabaseRegistryBeanTest}); the other tests in this module never see them. They reach
 * the test's database through the coordinates {@link PostgresTestResource} publishes.
 */
public final class OwnShardingBeans {

    public static final String SWITCH = "ekbatan-test.own-sharding-bean";

    private OwnShardingBeans() {}

    static DataSourceConfig theTestDatabase() {
        var config = ConfigProvider.getConfig();
        var prefix = "ekbatan.sharding.groups[0].members[0].configs.primaryConfig.";
        return DataSourceConfig.Builder.dataSourceConfig()
                .jdbcUrl(config.getValue(prefix + "jdbcUrl", String.class))
                .username(config.getValue(prefix + "username", String.class))
                .password(config.getValue(prefix + "password", String.class))
                .driverClassName("org.postgresql.Driver")
                .build();
    }

    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "sharding-config")
    public static class OwnShardingConfig {
        @Produces
        @Singleton
        ShardingConfig ownShardingConfig() {
            return ShardingConfig.Builder.shardingConfig()
                    .defaultShard(ShardIdentifier.DEFAULT)
                    .withGroup(ShardGroupConfig.Builder.shardGroupConfig()
                            .group(0)
                            .name("global")
                            .withMember(ShardMemberConfig.Builder.shardMemberConfig()
                                    .member(0)
                                    .primaryConfig(theTestDatabase())
                                    .withConfig("jobsConfig", theTestDatabase())
                                    .build())
                            .build())
                    .eventlogSchema("own_eventlog")
                    .build();
        }
    }

    @Singleton
    @IfBuildProperty(name = SWITCH, stringValue = "registry")
    public static class OwnDatabaseRegistry {
        @Produces
        @Singleton
        DatabaseRegistry ownDatabaseRegistry() {
            var provider = ConnectionProvider.hikariConnectionProvider(theTestDatabase());
            return DatabaseRegistry.Builder.databaseRegistry()
                    .withDatabase(new TransactionManager(provider, provider, SQLDialect.POSTGRES))
                    .withEventlogSchema("own_eventlog")
                    .build();
        }

        void close(@Disposes DatabaseRegistry registry) {
            registry.close();
        }
    }
}
