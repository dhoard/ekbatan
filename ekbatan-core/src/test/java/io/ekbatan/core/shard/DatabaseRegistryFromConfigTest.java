package io.ekbatan.core.shard;

import static io.ekbatan.core.config.DataSourceConfig.Builder.dataSourceConfig;
import static io.ekbatan.core.config.ShardGroupConfig.Builder.shardGroupConfig;
import static io.ekbatan.core.config.ShardMemberConfig.Builder.shardMemberConfig;
import static io.ekbatan.core.config.ShardingConfig.Builder.shardingConfig;
import static io.ekbatan.core.shard.DatabaseRegistry.Builder.databaseRegistry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import io.ekbatan.core.config.DataSourceConfig;
import io.ekbatan.core.persistence.ConnectionProvider;
import io.ekbatan.core.persistence.TransactionManager;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.Test;

class DatabaseRegistryFromConfigTest {

    private static final DataSourceConfig PG_CONFIG_G0_M0 = dataSourceConfig()
            .jdbcUrl("jdbc:postgresql://host-g0-m0:5432/db")
            .username("user")
            .password("pass")
            .maximumPoolSize(5)
            .build();

    private static final DataSourceConfig PG_CONFIG_G0_M1 = dataSourceConfig()
            .jdbcUrl("jdbc:postgresql://host-g0-m1:5432/db")
            .username("user")
            .password("pass")
            .maximumPoolSize(5)
            .build();

    private static final DataSourceConfig PG_CONFIG_G1_M0 = dataSourceConfig()
            .jdbcUrl("jdbc:postgresql://host-g1-m0:5432/db")
            .username("user")
            .password("pass")
            .maximumPoolSize(5)
            .build();

    @Test
    void should_create_registry_with_two_shards_across_two_groups() {
        // GIVEN
        var config = shardingConfig()
                .defaultShard(ShardIdentifier.of(0, 0))
                .withGroup(shardGroupConfig()
                        .group(0)
                        .name("global")
                        .withMember(shardMemberConfig()
                                .member(0)
                                .name("default")
                                .primaryConfig(PG_CONFIG_G0_M0)
                                .secondaryConfig(PG_CONFIG_G0_M0)
                                .build())
                        .build())
                .withGroup(shardGroupConfig()
                        .group(1)
                        .name("mexico")
                        .withMember(shardMemberConfig()
                                .member(0)
                                .name("mexico-1")
                                .primaryConfig(PG_CONFIG_G1_M0)
                                .secondaryConfig(PG_CONFIG_G1_M0)
                                .build())
                        .build())
                .build();

        // WHEN
        var registry = DatabaseRegistry.fromConfig(config);

        // THEN
        assertThat(registry.defaultShard).isEqualTo(ShardIdentifier.of(0, 0));
        assertThat(registry.primary).hasSize(2);
        assertThat(registry.secondary).hasSize(2);
        assertThat(registry.transactionManager(ShardIdentifier.of(0, 0))).isNotNull();
        assertThat(registry.transactionManager(ShardIdentifier.of(1, 0))).isNotNull();
        assertThat(registry.transactionManager(ShardIdentifier.of(0, 0)).dialect)
                .isEqualTo(SQLDialect.POSTGRES);
    }

    @Test
    void should_create_registry_with_single_shard() {
        // GIVEN
        var config = shardingConfig()
                .defaultShard(ShardIdentifier.of(0, 0))
                .withGroup(shardGroupConfig()
                        .group(0)
                        .name("default")
                        .withMember(shardMemberConfig()
                                .member(0)
                                .primaryConfig(PG_CONFIG_G0_M0)
                                .secondaryConfig(PG_CONFIG_G0_M0)
                                .build())
                        .build())
                .build();

        // WHEN
        var registry = DatabaseRegistry.fromConfig(config);

        // THEN
        assertThat(registry.primary).hasSize(1);
        assertThat(registry.defaultTransactionManager()).isNotNull();
    }

    @Test
    void should_create_registry_with_multiple_members_in_one_group() {
        // GIVEN
        var config = shardingConfig()
                .defaultShard(ShardIdentifier.of(0, 0))
                .withGroup(shardGroupConfig()
                        .group(0)
                        .name("global")
                        .withMember(shardMemberConfig()
                                .member(0)
                                .primaryConfig(PG_CONFIG_G0_M0)
                                .secondaryConfig(PG_CONFIG_G0_M0)
                                .build())
                        .withMember(shardMemberConfig()
                                .member(1)
                                .primaryConfig(PG_CONFIG_G0_M1)
                                .secondaryConfig(PG_CONFIG_G0_M1)
                                .build())
                        .build())
                .build();

        // WHEN
        var registry = DatabaseRegistry.fromConfig(config);

        // THEN
        assertThat(registry.primary).hasSize(2);
        assertThat(registry.transactionManager(ShardIdentifier.of(0, 0)))
                .isNotSameAs(registry.transactionManager(ShardIdentifier.of(0, 1)));
    }

    @Test
    void should_derive_dialect_from_member_config() {
        // GIVEN
        var config = shardingConfig()
                .defaultShard(ShardIdentifier.of(0, 0))
                .withGroup(shardGroupConfig()
                        .group(0)
                        .name("postgres-group")
                        .withMember(shardMemberConfig()
                                .member(0)
                                .primaryConfig(PG_CONFIG_G0_M0)
                                .secondaryConfig(PG_CONFIG_G0_M0)
                                .build())
                        .build())
                .build();

        // WHEN
        var registry = DatabaseRegistry.fromConfig(config);

        // THEN - dialect derived from JDBC URL
        assertThat(registry.transactionManager(ShardIdentifier.of(0, 0)).dialect)
                .isEqualTo(SQLDialect.POSTGRES);
    }

    @Test
    void should_fail_when_default_shard_not_in_config() {
        // GIVEN
        var config = shardingConfig()
                .defaultShard(ShardIdentifier.of(9, 9))
                .withGroup(shardGroupConfig()
                        .group(0)
                        .name("global")
                        .withMember(shardMemberConfig()
                                .member(0)
                                .primaryConfig(PG_CONFIG_G0_M0)
                                .secondaryConfig(PG_CONFIG_G0_M0)
                                .build())
                        .build())
                .build();

        // WHEN / THEN
        assertThatThrownBy(() -> DatabaseRegistry.fromConfig(config))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("defaultShard must reference a registered database");
    }

    @Test
    void should_set_default_transaction_manager_correctly() {
        // GIVEN
        var config = shardingConfig()
                .defaultShard(ShardIdentifier.of(1, 0))
                .withGroup(shardGroupConfig()
                        .group(0)
                        .name("global")
                        .withMember(shardMemberConfig()
                                .member(0)
                                .primaryConfig(PG_CONFIG_G0_M0)
                                .secondaryConfig(PG_CONFIG_G0_M0)
                                .build())
                        .build())
                .withGroup(shardGroupConfig()
                        .group(1)
                        .name("mexico")
                        .withMember(shardMemberConfig()
                                .member(0)
                                .primaryConfig(PG_CONFIG_G1_M0)
                                .secondaryConfig(PG_CONFIG_G1_M0)
                                .build())
                        .build())
                .build();

        // WHEN
        var registry = DatabaseRegistry.fromConfig(config);

        // THEN - default points to (1, 0), not (0, 0)
        assertThat(registry.defaultShard).isEqualTo(ShardIdentifier.of(1, 0));
        assertThat(registry.defaultTransactionManager())
                .isSameAs(registry.transactionManager(ShardIdentifier.of(1, 0)));
    }

    // -- an unregistered shard says so, and can be made to refuse ---------------------------

    @Test
    void should_fall_back_to_the_default_for_an_unregistered_shard() {
        // GIVEN - two shards, and an identifier naming neither
        var registry = DatabaseRegistry.fromConfig(twoShards(null));

        // WHEN / THEN - the historical behaviour, unchanged, and still the default policy
        assertThat(registry.unknownShardPolicy).isEqualTo(UnknownShardPolicy.USE_DEFAULT_SHARD);
        assertThat(registry.effectiveShard(ShardIdentifier.of(9, 9))).isEqualTo(ShardIdentifier.of(0, 0));
        assertThat(registry.effectiveShard(ShardIdentifier.of(1, 0))).isEqualTo(ShardIdentifier.of(1, 0));
    }

    @Test
    void should_fail_on_an_unregistered_shard_when_configured_to() {
        // GIVEN - a deployment that holds the whole layout, so an unregistered shard is a bug
        var registry = DatabaseRegistry.fromConfig(twoShards(UnknownShardPolicy.FAIL));

        // WHEN / THEN
        assertThatThrownBy(() -> registry.effectiveShard(ShardIdentifier.of(9, 9)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is not registered and unknownShardPolicy is FAIL");

        // AND - a registered shard is unaffected
        assertThat(registry.effectiveShard(ShardIdentifier.of(1, 0))).isEqualTo(ShardIdentifier.of(1, 0));
    }

    @Test
    void should_use_default_shard_when_the_config_does_not_name_a_policy() {
        assertThat(twoShards(null).unknownShardPolicy).isEqualTo(UnknownShardPolicy.USE_DEFAULT_SHARD);
    }

    // -- the schema that holds the event tables ----------------------------------------------

    @Test
    void should_name_the_event_tables_schema_eventlog_when_nothing_sets_it() {
        try (var fromConfig = DatabaseRegistry.fromConfig(twoShards(null));
                var built = databaseRegistry().withDatabase(oneShard()).build()) {
            assertThat(fromConfig.eventlogSchema).isEqualTo("eventlog");
            assertThat(built.eventlogSchema).isEqualTo("eventlog");
        }
    }

    @Test
    void should_copy_the_event_tables_schema_from_the_config() {
        var config = shardingConfig()
                .defaultShard(ShardIdentifier.of(0, 0))
                .withGroup(shardGroupConfig()
                        .group(0)
                        .name("global")
                        .withMember(shardMemberConfig()
                                .member(0)
                                .primaryConfig(PG_CONFIG_G0_M0)
                                .build())
                        .build())
                .eventlogSchema("orders_eventlog")
                .build();

        try (var registry = DatabaseRegistry.fromConfig(config)) {
            assertThat(registry.eventlogSchema).isEqualTo("orders_eventlog");
        }
    }

    @Test
    void should_refuse_an_event_tables_schema_the_migrations_and_the_queries_would_not_agree_on() {
        assertThatThrownBy(() -> databaseRegistry().withEventlogSchema("Orders"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("eventlogSchema must be 1 to 63 lowercase letters, digits or underscores, not starting"
                        + " with a digit; got 'Orders'");
    }

    @Test
    void should_take_null_for_the_default_event_tables_schema_like_the_other_settings() {
        try (var registry = databaseRegistry()
                .withDatabase(oneShard())
                .withEventlogSchema(null)
                .build()) {
            assertThat(registry.eventlogSchema).isEqualTo("eventlog");
        }
    }

    @Test
    void should_leave_the_registrys_own_contexts_on_eventlog_whatever_the_event_tables_schema() {
        // GIVEN - the app's own query on an eventlog schema of its own
        var appsOwn = DSL.table(DSL.name("eventlog", "events"));

        try (var registry = databaseRegistry()
                .withDatabase(oneShard())
                .withEventlogSchema("orders_eventlog")
                .build()) {
            // WHEN
            var primary = registry.primary
                    .get(ShardIdentifier.of(0, 0))
                    .selectCount()
                    .from(appsOwn)
                    .getSQL();
            var secondary = registry.secondary
                    .get(ShardIdentifier.of(0, 0))
                    .selectCount()
                    .from(appsOwn)
                    .getSQL();

            // THEN - only Ekbatan's own event-table queries move
            assertThat(primary).contains("\"eventlog\".\"events\"").doesNotContain("orders_eventlog");
            assertThat(secondary).contains("\"eventlog\".\"events\"").doesNotContain("orders_eventlog");
        }
    }

    /**
     * The rule and the default as the Java, Python and Rust ports compare them: the same names
     * refused with the same message, the same default. Printed as {@code PROBE} lines for that
     * comparison.
     */
    @Test
    void should_refuse_and_default_exactly_as_the_other_ports_do() {
        // GIVEN
        var names = java.util.List.of("Orders", "orders-log", "1x", "", "a".repeat(64));

        // WHEN
        var message = catchThrowable(() -> databaseRegistry().withEventlogSchema("Orders"))
                .getMessage();
        var refused = new java.util.ArrayList<String>();
        for (var name : names) {
            if (catchThrowable(() -> databaseRegistry().withEventlogSchema(name)) instanceof IllegalArgumentException) {
                refused.add(name.isEmpty() ? "<empty>" : name.length() == 64 ? "<64 chars>" : name);
            }
        }
        String defaultName;
        try (var registry = DatabaseRegistry.fromConfig(twoShards(null))) {
            defaultName = registry.eventlogSchema;
        }

        // THEN
        assertThat(message)
                .isEqualTo("eventlogSchema must be 1 to 63 lowercase letters, digits or underscores, not starting"
                        + " with a digit; got 'Orders'");
        assertThat(refused).containsExactly("Orders", "orders-log", "1x", "<empty>", "<64 chars>");
        assertThat(defaultName).isEqualTo("eventlog");
        System.out.println("PROBE validate.message: " + message);
        System.out.println("PROBE validate.refused: " + String.join(", ", refused));
        System.out.println("PROBE default.eventlog_schema: " + defaultName);
    }

    private static TransactionManager oneShard() {
        var provider = ConnectionProvider.hikariConnectionProvider(PG_CONFIG_G0_M0);
        return new TransactionManager(provider, provider, SQLDialect.POSTGRES, ShardIdentifier.of(0, 0));
    }

    private static io.ekbatan.core.config.ShardingConfig twoShards(UnknownShardPolicy policy) {
        var builder = shardingConfig()
                .defaultShard(ShardIdentifier.of(0, 0))
                .withGroup(shardGroupConfig()
                        .group(0)
                        .name("global")
                        .withMember(shardMemberConfig()
                                .member(0)
                                .name("global")
                                .primaryConfig(PG_CONFIG_G0_M0)
                                .build())
                        .build())
                .withGroup(shardGroupConfig()
                        .group(1)
                        .name("mexico")
                        .withMember(shardMemberConfig()
                                .member(0)
                                .name("mexico")
                                .primaryConfig(PG_CONFIG_G1_M0)
                                .build())
                        .build());
        if (policy != null) {
            builder = builder.unknownShardPolicy(policy);
        }
        return builder.build();
    }
}
