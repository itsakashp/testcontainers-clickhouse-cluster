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

    // ---------------------------------------------------------------- materialized views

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
