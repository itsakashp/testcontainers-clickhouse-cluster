package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Pauses that outlast the Keeper session, which is as short as a user would want it here. */
@Testcontainers
class KeeperSessionIT {

    @Container
    static final ClickHouseTestCluster cluster = ClickHouseTestCluster.builder(TestImages.SERVER)
            .shards(1)
            .replicas(2)
            .keeperSessionTimeout(Duration.ofSeconds(3))
            .build();

    private final ClusterNode entry = cluster.node(1, 1);
    private final ClusterNode replica = cluster.node(1, 2);

    /** Keeper doesn't grant less than 10 seconds by default, and 26.3 notices no sooner than that. */
    @Test
    void tablesTurnReadOnlyAfterTheSessionTimeoutAndRecover() {
        createReplicatedTable("without_keeper");
        entry.execute("INSERT INTO default.without_keeper VALUES (1)");
        cluster.awaitReplication();
        String insert = "INSERT INTO default.without_keeper SETTINGS insert_keeper_max_retries = 0 VALUES (2)";
        cluster.keeper().pause();
        try {
            assertTimeout(Duration.ofSeconds(7), () -> {
                assertFailsWith(ClusterQueryException.KEEPER_EXCEPTION, () -> entry.execute(insert));
                Poll.until("both servers have noticed", Duration.ofSeconds(5), () -> cluster.nodes().stream()
                        .allMatch(node -> node.query("SELECT min(is_readonly) FROM system.replicas").equals("1")));
            });

            assertFailsWith(ClusterQueryException.TABLE_IS_READ_ONLY, () -> entry.execute(insert));
            assertEquals("1", replica.query("SELECT * FROM default.without_keeper"));
        } finally {
            cluster.keeper().unpause();
        }

        entry.execute("INSERT INTO default.without_keeper VALUES (3)");
        cluster.awaitReplication();
        assertEquals("1\n3", replica.query("SELECT * FROM default.without_keeper ORDER BY id"));
    }

    @Test
    void aServerThatLostItsSessionCatchesUp() {
        createReplicatedTable("long_pause");
        replica.pause();
        try {
            Poll.until("Keeper has closed the paused server's session", Duration.ofSeconds(10), () -> entry.query("""
                    SELECT count() FROM system.zookeeper
                    WHERE path = '/clickhouse/tables/1/default/long_pause/replicas/ch-s1-r2' AND name = 'is_active'
                    """).equals("0"));
            entry.execute("INSERT INTO default.long_pause VALUES (1)");
            assertFailsWith(ClusterQueryException.TIMEOUT_EXCEEDED, () -> entry.execute(
                    "ALTER TABLE default.long_pause ON CLUSTER '{cluster}' ADD COLUMN note String DEFAULT 'new'"));
        } finally {
            replica.unpause();
        }

        cluster.awaitDdlQueue();
        cluster.awaitReplication();
        assertEquals("1\tnew", replica.query("SELECT * FROM default.long_pause"));
        cluster.assertSchemaConsistent();
    }

    private static void createReplicatedTable(String name) {
        cluster.execute("""
                CREATE TABLE default.%s ON CLUSTER '{cluster}' (id UInt64)
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
                ORDER BY id
                """.formatted(name));
    }

    private static void assertFailsWith(int errorCode, Executable call) {
        ClusterQueryException e = assertThrows(ClusterQueryException.class, call);
        assertEquals(errorCode, e.errorCode(), e::getMessage);
    }
}
