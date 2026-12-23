package example;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.itsakashp.clickhouse.testcluster.ClickHouseTestCluster;
import io.github.itsakashp.clickhouse.testcluster.ClusterNode;
import io.github.itsakashp.clickhouse.testcluster.ClusterQueryException;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class FailureInjectionTest {

    @Container
    static final ClickHouseTestCluster cluster =
            ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8")
                    .shards(2)
                    .replicas(2)
                    .build();

    // region failure
    @Test
    void onClusterDdlCatchesUpWhenAReplicaComesBack() {
        cluster.execute("""
                CREATE TABLE default.events_local ON CLUSTER '{cluster}' (id UInt64)
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
                ORDER BY id
                """);

        ClusterNode replica = cluster.node(2, 2);
        replica.pause();

        // Reaches 3 of the 4 servers, then times out waiting for the paused one
        ClusterQueryException e = assertThrows(ClusterQueryException.class, () -> cluster.execute(
                "ALTER TABLE default.events_local ON CLUSTER '{cluster}' ADD COLUMN note String"));
        assertEquals(ClusterQueryException.TIMEOUT_EXCEEDED, e.errorCode());

        replica.unpause();
        cluster.awaitDdlQueue();    // the paused server picks the task up from Keeper...
        cluster.awaitReplication(); // ...and catches up on the metadata change
        cluster.assertSchemaConsistent();
    }
    // endregion failure
}
