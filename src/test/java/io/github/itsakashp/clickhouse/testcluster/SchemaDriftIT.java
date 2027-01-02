package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Every kind of drift, made by running DDL on one server only. Each test has a database of its own,
 * named after the test, that starts out the same on all four servers.
 */
@Testcontainers
class SchemaDriftIT {

    @Container
    static final ClickHouseTestCluster cluster =
            ClickHouseTestCluster.builder(TestImages.SERVER).shards(2).replicas(2).build();

    private final ClusterNode oddOneOut = cluster.node(2, 1);
    private String database;

    @BeforeEach
    void createTheSameTableOnEveryServer(TestInfo test) {
        database = test.getTestMethod().orElseThrow().getName();
        cluster.execute("CREATE DATABASE " + database + " ON CLUSTER '{cluster}'");
        cluster.execute(sql("""
                CREATE TABLE db.orders ON CLUSTER '{cluster}' (id UInt64, amount Int32)
                ENGINE = MergeTree ORDER BY id
                """));
        cluster.assertSchemaConsistent(database);
    }

    // ---------------------------------------------------------------- tables, engines and keys

    @Test
    void missingTable() {
        oddOneOut.execute(sql("DROP TABLE db.orders"));

        assertDrift("MISSING_TABLE   db.orders on ch-s2-r1: missing, but exists on ch-s1-r1, ch-s1-r2, ch-s2-r2");
    }

    @Test
    void differentEngine() {
        oddOneOut.execute(sql("DROP TABLE db.orders SYNC"));
        oddOneOut.execute(sql("""
                CREATE TABLE db.orders (id UInt64, amount Int32)
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
                ORDER BY id
                """));

        assertDrift("ENGINE_MISMATCH db.orders on ch-s2-r1: engine is ReplicatedMergeTree, not MergeTree");
    }

    @Test
    void differentSortingKey() {
        oddOneOut.execute(sql("DROP TABLE db.orders SYNC"));
        oddOneOut.execute(sql("""
                CREATE TABLE db.orders (id UInt64, amount Int32)
                ENGINE = MergeTree PRIMARY KEY id ORDER BY (id, amount)
                """));

        assertDrift("KEY_MISMATCH    db.orders on ch-s2-r1: sorting key is (id, amount), not (id)");
    }

    @Test
    void differentPartitionKey() {
        oddOneOut.execute(sql("DROP TABLE db.orders SYNC"));
        oddOneOut.execute(sql("""
                CREATE TABLE db.orders (id UInt64, amount Int32)
                ENGINE = MergeTree PARTITION BY id % 10 ORDER BY id
                """));

        assertDrift("KEY_MISMATCH    db.orders on ch-s2-r1: partition key is (id % 10), not ()");
    }

    @Test
    void differentDistributedTarget() {
        cluster.execute(sql("""
                CREATE TABLE db.all_orders ON CLUSTER '{cluster}' AS db.orders
                ENGINE = Distributed('{cluster}', 'db', orders)
                """));
        oddOneOut.execute(sql("""
                CREATE OR REPLACE TABLE db.all_orders AS db.orders
                ENGINE = Distributed('{cluster}', 'db', old_orders)
                """));

        assertDrift("ENGINE_MISMATCH db.all_orders on ch-s2-r1: engine is "
                + "Distributed('{cluster}', 'db', 'old_orders'), not Distributed('{cluster}', 'db', 'orders')");
    }

    // ---------------------------------------------------------------- TTLs, settings and comments

    @Test
    void differentTtl() {
        oddOneOut.execute(sql("ALTER TABLE db.orders MODIFY TTL toDateTime(id) + INTERVAL 1 DAY"));

        assertDrift("TTL_MISMATCH    db.orders on ch-s2-r1: TTL is toDateTime(id) + toIntervalDay(1), not none");
    }

    @Test
    void differentSetting() {
        oddOneOut.execute(sql("ALTER TABLE db.orders MODIFY SETTING merge_with_ttl_timeout = 100"));

        assertDrift("SETTING_MISMATCH db.orders on ch-s2-r1: setting merge_with_ttl_timeout is 100, not unset");
    }

    /** Any other ALTER of a replicated table also reaches the shard's other replica. */
    @Test
    void settingsAndCommentsAreNotReplicated() {
        cluster.execute(sql("""
                CREATE TABLE db.events ON CLUSTER '{cluster}' (id UInt64)
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
                ORDER BY id
                """));
        oddOneOut.execute(sql("ALTER TABLE db.events MODIFY SETTING merge_with_ttl_timeout = 100"));
        cluster.awaitReplication();

        assertDrift("SETTING_MISMATCH db.events on ch-s2-r1: setting merge_with_ttl_timeout is 100, not unset");

        cluster.execute(sql("""
                ALTER TABLE db.events ON CLUSTER '{cluster}' MODIFY SETTING merge_with_ttl_timeout = 100
                """));
        cluster.assertSchemaConsistent(database);

        oddOneOut.execute(sql("ALTER TABLE db.events COMMENT COLUMN id 'the key'"));
        cluster.awaitReplication();

        assertDrift("COMMENT_MISMATCH db.events on ch-s2-r1: comment on column id is 'the key', not none");

        cluster.execute(sql("ALTER TABLE db.events ON CLUSTER '{cluster}' COMMENT COLUMN id 'the key'"));
        cluster.assertSchemaConsistent(database);
    }

    @Test
    void differentComment() {
        oddOneOut.execute(sql("ALTER TABLE db.orders MODIFY COMMENT 'it''s new'"));

        assertDrift("COMMENT_MISMATCH db.orders on ch-s2-r1: comment is 'it\\'s new', not none");
    }

    // ---------------------------------------------------------------- indexes, projections and constraints

    @Test
    void extraIndex() {
        oddOneOut.execute(sql("ALTER TABLE db.orders ADD INDEX by_amount amount TYPE minmax GRANULARITY 1"));

        assertDrift("INDEX_MISMATCH  db.orders on ch-s2-r1: index by_amount exists only here");
    }

    @Test
    void differentIndex() {
        cluster.execute(sql("ALTER TABLE db.orders ON CLUSTER '{cluster}' ADD INDEX by_amount amount TYPE minmax"));
        oddOneOut.execute(sql("ALTER TABLE db.orders DROP INDEX by_amount, ADD INDEX by_amount amount TYPE set(10)"));

        assertDrift("INDEX_MISMATCH  db.orders on ch-s2-r1: index by_amount is amount TYPE set(10) GRANULARITY 1, "
                + "not amount TYPE minmax GRANULARITY 1");
    }

    @Test
    void extraProjection() {
        oddOneOut.execute(sql("ALTER TABLE db.orders ADD PROJECTION by_amount (SELECT id ORDER BY amount)"));

        assertDrift("PROJECTION_MISMATCH db.orders on ch-s2-r1: projection by_amount exists only here");
    }

    @Test
    void extraConstraint() {
        oddOneOut.execute(sql("ALTER TABLE db.orders ADD CONSTRAINT positive CHECK amount > 0"));

        assertDrift("CONSTRAINT_MISMATCH db.orders on ch-s2-r1: constraint positive exists only here");
    }

    // ---------------------------------------------------------------- columns

    @Test
    void missingColumn() {
        oddOneOut.execute(sql("ALTER TABLE db.orders DROP COLUMN amount"));

        assertDrift("COLUMN_MISMATCH db.orders on ch-s2-r1: column amount is missing");
    }

    @Test
    void changedColumnType() {
        oddOneOut.execute(sql("ALTER TABLE db.orders MODIFY COLUMN amount Int64"));

        assertDrift("COLUMN_MISMATCH db.orders on ch-s2-r1: column amount is Int64, not Int32");
    }

    @Test
    void changedColumnDefault() {
        oddOneOut.execute(sql("ALTER TABLE db.orders MODIFY COLUMN amount Int32 DEFAULT 7"));

        assertDrift("COLUMN_MISMATCH db.orders on ch-s2-r1: column amount has DEFAULT 7, not no default");
    }

    @Test
    void movedColumn() {
        oddOneOut.execute(sql("ALTER TABLE db.orders MODIFY COLUMN amount Int32 FIRST"));

        assertDrift("COLUMN_MISMATCH db.orders on ch-s2-r1: columns are in the order amount, id, not id, amount");
    }

    @Test
    void changedColumnCodec() {
        oddOneOut.execute(sql("ALTER TABLE db.orders MODIFY COLUMN amount Int32 CODEC(ZSTD)"));

        assertDrift("COLUMN_MISMATCH db.orders on ch-s2-r1: codec of column amount is CODEC(ZSTD(1)), not none");
    }

    @Test
    void changedColumnComment() {
        oddOneOut.execute(sql("ALTER TABLE db.orders COMMENT COLUMN amount 'in cents'"));

        assertDrift("COMMENT_MISMATCH db.orders on ch-s2-r1: comment on column amount is 'in cents', not none");
    }

    /** Replication carries the change to the other replica of the shard, but not to the other shard. */
    @Test
    void forgottenOnCluster() {
        cluster.execute(sql("""
                CREATE TABLE db.events ON CLUSTER '{cluster}' (id UInt64)
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
                ORDER BY id
                """));
        cluster.execute(sql("ALTER TABLE db.events ADD COLUMN note String"));
        cluster.awaitReplication();

        assertDrift("COLUMN_MISMATCH db.events on ch-s2-r1, ch-s2-r2: column note is missing");
    }

    // ---------------------------------------------------------------- views

    @Test
    void differentViewQuery() {
        cluster.execute(sql("""
                CREATE VIEW db.big ON CLUSTER '{cluster}' AS SELECT id FROM db.orders WHERE amount > 100
                """));
        oddOneOut.execute(sql("CREATE OR REPLACE VIEW db.big AS SELECT id FROM db.orders WHERE amount > 10"));

        assertDrift("QUERY_MISMATCH  db.big on ch-s2-r1: query is SELECT id FROM db.orders WHERE amount > 10, "
                + "not SELECT id FROM db.orders WHERE amount > 100");
    }

    @Test
    void differentMaterializedViewQuery() {
        cluster.execute(sql("CREATE TABLE db.big ON CLUSTER '{cluster}' AS db.orders"));
        cluster.execute(sql("""
                CREATE MATERIALIZED VIEW db.to_big ON CLUSTER '{cluster}' TO db.big
                AS SELECT * FROM db.orders WHERE amount > 100
                """));
        oddOneOut.execute(sql("ALTER TABLE db.to_big MODIFY QUERY SELECT * FROM db.orders WHERE amount > 10"));

        assertDrift("QUERY_MISMATCH  db.to_big on ch-s2-r1: query is SELECT * FROM db.orders WHERE amount > 10, "
                + "not SELECT * FROM db.orders WHERE amount > 100");
    }

    /** Each server gives its view a UUID of its own, and the view's inner table is named after it. */
    @Test
    void innerTablesAreComparedByView() {
        for (ClusterNode node : cluster.nodes()) {
            createView(node, "SummingMergeTree");
        }
        cluster.assertSchemaConsistent(database);

        oddOneOut.execute(sql("DROP VIEW db.totals SYNC"));
        createView(oddOneOut, "AggregatingMergeTree");

        assertDrift("ENGINE_MISMATCH db.totals (inner table) on ch-s2-r1: "
                + "engine is AggregatingMergeTree, not SummingMergeTree");
    }

    /** While it's being refreshed, a view has a second inner table on that server only. */
    @Test
    void aViewBeingRefreshedIsNotDrift() {
        cluster.execute(sql("""
                CREATE MATERIALIZED VIEW db.slow ON CLUSTER '{cluster}' REFRESH EVERY 1 YEAR (id UInt64)
                ENGINE = MergeTree ORDER BY id EMPTY
                AS SELECT number AS id FROM numbers(10) WHERE NOT sleepEachRow(1) SETTINGS max_block_size = 1
                """));
        oddOneOut.execute(sql("SYSTEM REFRESH VIEW db.slow"));
        String refreshing = sql("SELECT count() FROM system.tables WHERE database = 'db' AND startsWith(name, '.tmp')");
        Poll.until("the view is being refreshed", Duration.ofSeconds(10),
                () -> oddOneOut.query(refreshing).equals("1"));

        cluster.assertSchemaConsistent(database);

        assertEquals("1", oddOneOut.query(refreshing), "the refresh ended before the comparison did");
    }

    // ---------------------------------------------------------------- healthy clusters

    /** Every server gets its own Keeper path and replica name here, and its own names for inner tables. */
    @Test
    void aHealthyClusterHasNoDrift() {
        for (ClusterNode node : cluster.nodes()) {
            node.execute(sql("""
                    CREATE TABLE db.events (
                        day Date,
                        id UInt64 COMMENT 'it''s the key' CODEC(Delta, ZSTD),
                        note String DEFAULT 'none',
                        INDEX by_note note TYPE bloom_filter,
                        PROJECTION by_day (SELECT id ORDER BY day),
                        CONSTRAINT positive CHECK id > 0
                    )
                    ENGINE = ReplicatedMergeTree('/clickhouse/%d/db.events', '%s')
                    ORDER BY id TTL day + INTERVAL 1 YEAR SETTINGS merge_with_ttl_timeout = 100
                    COMMENT 'one row per event'
                    """).formatted(node.shard(), node.hostname()));
            node.execute(sql("""
                    CREATE TABLE db.all_events AS db.events
                    ENGINE = Distributed('{cluster}', 'db', events, cityHash64(id))
                    """));
            node.execute(sql("CREATE TABLE db.days (day Date, events UInt64) ENGINE = SummingMergeTree ORDER BY day"));
            node.execute(sql("""
                    CREATE MATERIALIZED VIEW db.to_days TO db.days
                    AS SELECT day, count() AS events FROM db.events GROUP BY day
                    """));
            node.execute(sql("""
                    CREATE MATERIALIZED VIEW db.notes ENGINE = SummingMergeTree ORDER BY note
                    SETTINGS index_granularity = 1024
                    AS SELECT note, count() AS events FROM db.events GROUP BY note
                    """));
            node.execute(sql("CREATE VIEW db.recent AS SELECT * FROM db.all_events WHERE day > today() - 7"));
        }
        assertEquals("4\t4", cluster.query(sql("""
                SELECT uniqExactIf(engine_full, name = 'events'), uniqExactIf(name, startsWith(name, '.inner'))
                FROM clusterAllReplicas('{cluster}', system.tables) WHERE database = 'db'
                """)), "the servers' own names");

        cluster.assertSchemaConsistent(database);
    }

    /** Since 26.8, a CREATE keeps them, but an ALTER that comes through Keeper doesn't. */
    @Test
    void parenthesesThatChangeNothingAreNotDrift() {
        cluster.execute(sql("""
                CREATE TABLE db.events ON CLUSTER '{cluster}' (
                    id UInt64,
                    half UInt64 DEFAULT (id / 2),
                    INDEX by_half (half) TYPE minmax,
                    PROJECTION by_half (SELECT (id) ORDER BY (half)),
                    CONSTRAINT positive CHECK (id > 0)
                )
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
                ORDER BY id TTL (toDateTime(id) + INTERVAL 1 DAY)
                """));

        // One shard loses everything and gets it back.
        oddOneOut.execute(sql("""
                ALTER TABLE db.events
                    DROP INDEX by_half, DROP PROJECTION by_half, DROP CONSTRAINT positive, REMOVE TTL
                """));
        oddOneOut.execute(sql("""
                ALTER TABLE db.events
                    ADD INDEX by_half (half) TYPE minmax,
                    ADD PROJECTION by_half (SELECT (id) ORDER BY (half)),
                    ADD CONSTRAINT positive CHECK (id > 0),
                    MODIFY TTL (toDateTime(id) + INTERVAL 1 DAY)
                """));
        cluster.awaitReplication();

        cluster.assertSchemaConsistent(database);
    }

    // ---------------------------------------------------------------- helpers

    private void createView(ClusterNode node, String engine) {
        node.execute(sql("""
                CREATE MATERIALIZED VIEW db.totals ENGINE = %s ORDER BY id
                AS SELECT id, sum(amount) AS amount FROM db.orders GROUP BY id
                """).formatted(engine));
    }

    /** Tests write {@code db} for their own database. */
    private String sql(String template) {
        return template.replace("db.", database + ".").replace("'db'", "'" + database + "'");
    }

    /** Expects exactly this one difference. */
    private void assertDrift(String difference) {
        AssertionError e = assertThrows(AssertionError.class, () -> cluster.assertSchemaConsistent(database));

        assertEquals("Schema drift in cluster test_cluster: 1 difference\n  " + sql(difference), e.getMessage());
    }
}
