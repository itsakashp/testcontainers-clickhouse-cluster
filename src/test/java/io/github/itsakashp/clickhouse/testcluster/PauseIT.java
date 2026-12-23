package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Pauses too short to end a Keeper session. {@link KeeperSessionIT} has the longer ones. */
@Testcontainers
class PauseIT {

    private static final Duration QUERY_TIMEOUT = Duration.ofSeconds(4);

    @Container
    static final ClickHouseTestCluster cluster = ClickHouseTestCluster.builder(TestImages.SERVER)
            .shards(1)
            .replicas(2)
            .ddlTaskTimeout(Duration.ofSeconds(2))
            .queryTimeout(QUERY_TIMEOUT)
            .build();

    private final ClusterNode entry = cluster.node(1, 1);
    private final ClusterNode replica = cluster.node(1, 2);
    private final ClusterMember keeper = cluster.keeper();

    // ---------------------------------------------------------------- a paused server

    @Test
    void pausingOrResumingTwiceDoesNothing() {
        assertFalse(replica.isPaused());
        replica.unpause();
        try {
            replica.pause();
            replica.pause();
            assertTrue(replica.isPaused());
            assertFalse(entry.isPaused());
        } finally {
            replica.unpause();
            replica.unpause();
        }
        assertFalse(replica.isPaused());
    }

    @Test
    void aPausedServerFailsACallWithinTheQueryTimeout() {
        replica.pause();
        try {
            ClusterQueryException e = assertTimeout(QUERY_TIMEOUT.plusSeconds(2),
                    () -> assertThrows(ClusterQueryException.class, () -> replica.query("SELECT 1")));

            assertEquals("ch-s1-r2 didn't answer within 4 s. It's paused.", e.getMessage());
            assertEquals(ClusterQueryException.NO_ERROR_CODE, e.errorCode());
            assertEquals("1", entry.query("SELECT 1"));
        } finally {
            replica.unpause();
        }
        assertEquals("1", replica.query("SELECT 1"));
    }

    @Test
    void aPausedServerRunsWhatItWasSentOnceItIsResumed() {
        replica.execute("CREATE TABLE default.late (id UInt64) ENGINE = MergeTree ORDER BY id");
        replica.pause();
        try {
            assertThrows(ClusterQueryException.class,
                    () -> replica.execute("INSERT INTO default.late VALUES (1)"));
        } finally {
            replica.unpause();
        }
        Poll.until("the row has arrived", Duration.ofSeconds(10),
                () -> replica.query("SELECT count() FROM default.late").equals("1"));
    }

    /** The entry server is the paused one, so the queue has to be read from another. */
    @Test
    void awaitDdlQueueNamesTheTaskAndTheServerThatHasNotFinishedIt() {
        entry.execute("CREATE TABLE default.dropped_late (id UInt64) ENGINE = Memory");
        entry.pause();
        try {
            ClusterQueryException timeout = assertThrows(ClusterQueryException.class,
                    () -> replica.execute("DROP TABLE IF EXISTS default.dropped_late ON CLUSTER '{cluster}'"));
            assertEquals(ClusterQueryException.TIMEOUT_EXCEEDED, timeout.errorCode(), timeout::getMessage);

            AssertionError e = assertThrows(AssertionError.class, () -> cluster.awaitDdlQueue(Duration.ofSeconds(1)));
            assertEquals("""
                    ON CLUSTER tasks didn't finish within 1 s (paused: ch-s1-r1):
                      query-N on ch-s1-r1: DROP TABLE IF EXISTS default.dropped_late ON CLUSTER test_cluster""",
                    e.getMessage().replaceAll("query-\\d+", "query-N"));
        } finally {
            entry.unpause();
        }
        cluster.awaitDdlQueue();
        assertEquals("0", entry.query("EXISTS TABLE default.dropped_late"));
    }

    @Test
    void awaitReplicationNamesAPausedServer() {
        replica.pause();
        try {
            AssertionError e = assertThrows(AssertionError.class, () -> cluster.awaitReplication(Duration.ofSeconds(1)));

            assertTrue(e.getMessage().startsWith("Replication didn't catch up within 1 s (paused: ch-s1-r2):\n"),
                    e::getMessage);
            assertTrue(e.getMessage().contains("\n  ch-s1-r2: can't list its tables. "), e::getMessage);
        } finally {
            replica.unpause();
        }
        cluster.awaitReplication();
    }

    /** Otherwise all of its tables would look like they're missing. */
    @Test
    void comparingSchemasFailsIfAServerIsPaused() {
        replica.pause();
        try {
            ClusterQueryException e = assertThrows(ClusterQueryException.class, cluster::schemaReport);

            assertEquals("ch-s1-r2 didn't answer within 4 s. It's paused.", e.getMessage());
        } finally {
            replica.unpause();
        }
    }

    // ---------------------------------------------------------------- a paused Keeper

    @Test
    void awaitReplicationKeepsToItsTimeoutHoweverManyTablesAreStuck() {
        for (int i = 1; i <= 5; i++) {
            cluster.execute("""
                    CREATE TABLE default.stuck_%d ON CLUSTER '{cluster}' (id UInt64)
                    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
                    ORDER BY id
                    """.formatted(i));
        }
        keeper.pause();
        try {
            AssertionError e = assertTimeout(Duration.ofSeconds(6), () -> assertThrows(AssertionError.class,
                    () -> cluster.awaitReplication(Duration.ofSeconds(2))));

            assertTrue(e.getMessage().startsWith("Replication didn't catch up within 2 s (paused: keeper):\n"),
                    e::getMessage);
            for (int i = 1; i <= 5; i++) {
                assertTrue(e.getMessage().contains("\n  ch-s1-r2 default.stuck_" + i + ": "), e::getMessage);
            }
        } finally {
            keeper.unpause();
        }
        cluster.awaitReplication();
    }

    @Test
    void awaitDdlQueueSaysWhenItCannotReadTheQueue() {
        keeper.pause();
        try {
            AssertionError e = assertTimeout(Duration.ofSeconds(6), () -> assertThrows(AssertionError.class,
                    () -> cluster.awaitDdlQueue(Duration.ofSeconds(2))));

            assertTrue(e.getMessage().startsWith("ON CLUSTER tasks didn't finish within 2 s (paused: keeper):\n"
                    + "  can't read the queue. "), e::getMessage);
        } finally {
            keeper.unpause();
        }
        cluster.awaitDdlQueue();
    }
}
