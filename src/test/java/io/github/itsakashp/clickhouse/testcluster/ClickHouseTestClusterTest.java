package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Everything about the builder and the cluster object that doesn't need Docker. */
class ClickHouseTestClusterTest {

    private static final String SERVER_IMAGE = "clickhouse/clickhouse-server:26.8";

    private final ClickHouseTestCluster.Builder builder = ClickHouseTestCluster.builder(SERVER_IMAGE);

    @Test
    void hasTheDocumentedDefaults() {
        ClickHouseTestCluster cluster = builder.build();

        assertEquals("test_cluster", cluster.clusterName());
        assertEquals(1, cluster.shards());
        assertEquals(2, cluster.replicasPerShard());
        assertEquals("test", cluster.username());
        assertEquals("test", cluster.password());
        assertEquals("ClickHouseTestCluster[test_cluster: 1 shard(s) x 2 replica(s), "
                + "clickhouse/clickhouse-server:26.8]", cluster.toString());
    }

    @Test
    void usesConfiguredSettings() {
        ClickHouseTestCluster cluster = ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.3")
                .shards(2)
                .replicas(3)
                .clusterName("orders")
                .credentials("app", "")
                .ddlTaskTimeout(Duration.ofSeconds(1))
                .keeperSessionTimeout(Duration.ofSeconds(3))
                .serverMemoryLimitMb(512)
                .queryTimeout(Duration.ofSeconds(3))
                .startupTimeout(Duration.ofMinutes(5))
                .serverConfig("<clickhouse><logger><level>warning</level></logger></clickhouse>")
                .usersConfig("<clickhouse/>")
                .build();

        assertEquals("orders", cluster.clusterName());
        assertEquals(2, cluster.shards());
        assertEquals(3, cluster.replicasPerShard());
        assertEquals("app", cluster.username());
        assertEquals("", cluster.password());
    }

    // ---------------------------------------------------------------- validation

    @Test
    void rejectsMissingImages() {
        assertThrows(NullPointerException.class, () -> ClickHouseTestCluster.builder(null));
        assertThrows(IllegalArgumentException.class, () -> ClickHouseTestCluster.builder("  "));
        assertThrows(IllegalArgumentException.class, () -> builder.keeperImage(" "));
    }

    @Test
    void rejectsEmptyTopologies() {
        assertThrows(IllegalArgumentException.class, () -> builder.shards(0));
        assertThrows(IllegalArgumentException.class, () -> builder.replicas(0));
    }

    @Test
    void rejectsNamesThatAreNotIdentifiers() {
        assertThrows(IllegalArgumentException.class, () -> builder.clusterName("test-cluster"));
        assertThrows(IllegalArgumentException.class, () -> builder.clusterName("1cluster"));
        assertThrows(NullPointerException.class, () -> builder.clusterName(null));
        assertThrows(IllegalArgumentException.class, () -> builder.credentials("bad user", "x"));
        assertThrows(NullPointerException.class, () -> builder.credentials("ok", null));
    }

    @Test
    void rejectsLimitsBelowTheirMinimum() {
        assertThrows(IllegalArgumentException.class, () -> builder.ddlTaskTimeout(Duration.ofMillis(999)));
        assertThrows(NullPointerException.class, () -> builder.ddlTaskTimeout(null));
        assertThrows(IllegalArgumentException.class, () -> builder.keeperSessionTimeout(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> builder.serverMemoryLimitMb(511));
        assertThrows(IllegalArgumentException.class, () -> builder.queryTimeout(Duration.ofSeconds(-1)));
        assertThrows(IllegalArgumentException.class, () -> builder.startupTimeout(Duration.ZERO));
    }

    /** ClickHouse's own error about an unfinished statement has to arrive before the library gives up. */
    @Test
    void rejectsAQueryTimeoutThatHidesAnUnfinishedOnClusterStatement() {
        builder.ddlTaskTimeout(Duration.ofMillis(4001)); // ClickHouse gets whole seconds: 5

        IllegalStateException e = assertThrows(IllegalStateException.class,
                builder.queryTimeout(Duration.ofMillis(6999))::build);

        assertEquals("queryTimeout must be at least PT7S when ddlTaskTimeout is PT4.001S, got PT6.999S. "
                + "Otherwise an ON CLUSTER statement can fail without ClickHouse's error.", e.getMessage());
        assertDoesNotThrow(builder.queryTimeout(Duration.ofSeconds(7))::build);
    }

    @Test
    void rejectsExtraConfigThatIsNotAClickHouseDocument() {
        assertThrows(IllegalArgumentException.class, () -> builder.serverConfig("<yandex/>"));
        assertThrows(IllegalArgumentException.class, () -> builder.usersConfig(""));
    }

    // ---------------------------------------------------------------- Keeper image

    @ParameterizedTest
    @CsvSource({
        "clickhouse/clickhouse-server:26.8,           clickhouse/clickhouse-keeper:26.8",
        "clickhouse/clickhouse-server:26.8-alpine,    clickhouse/clickhouse-keeper:26.8-alpine",
        "clickhouse/clickhouse-server,                clickhouse/clickhouse-keeper",
        "registry.local:5000/clickhouse/clickhouse-server:26.3, registry.local:5000/clickhouse/clickhouse-keeper:26.3",
        "registry.local:5000/clickhouse/clickhouse-server,      registry.local:5000/clickhouse/clickhouse-keeper",
    })
    void derivesTheKeeperImageFromTheServerImage(String serverImage, String keeperImage) {
        assertEquals(keeperImage, ClickHouseTestCluster.deriveKeeperImage(serverImage));
    }

    @ParameterizedTest
    @ValueSource(strings = {"clickhouse:26.8", "clickhouse/clickhouse-server@sha256:abc"})
    void refusesToGuessAKeeperImage(String serverImage) {
        assertThrows(IllegalStateException.class, () -> ClickHouseTestCluster.deriveKeeperImage(serverImage));
    }

    @Test
    void needsAnExplicitKeeperImageForOtherServerImages() {
        ClickHouseTestCluster.Builder official = ClickHouseTestCluster.builder("clickhouse:26.8");

        assertThrows(IllegalStateException.class, official::build);
        assertDoesNotThrow(() -> official.keeperImage("clickhouse/clickhouse-keeper:26.8").build());
    }

    // ---------------------------------------------------------------- before start()

    @Test
    void rejectsServersOutsideTheTopology() {
        ClickHouseTestCluster cluster = builder.shards(2).replicas(2).build();

        assertThrows(IllegalArgumentException.class, () -> cluster.node(0, 1));
        assertThrows(IllegalArgumentException.class, () -> cluster.node(3, 1));
        assertThrows(IllegalArgumentException.class, () -> cluster.node(1, 0));
        assertThrows(IllegalArgumentException.class, () -> cluster.node(1, 3));
    }

    @Test
    void rejectsInvalidWaitTimeouts() {
        ClickHouseTestCluster cluster = builder.build();

        assertThrows(IllegalArgumentException.class, () -> cluster.awaitReplication(Duration.ZERO));
        assertThrows(NullPointerException.class, () -> cluster.awaitDdlQueue(null));
    }

    @Test
    void listsServersByShardThenReplica() {
        ClickHouseTestCluster cluster = builder.shards(2).replicas(2).build();

        assertEquals(List.of("ch-s1-r1", "ch-s1-r2", "ch-s2-r1", "ch-s2-r2"),
                cluster.nodes().stream().map(ClusterNode::hostname).toList());
        assertThrows(UnsupportedOperationException.class, () -> cluster.nodes().clear());
    }

    @Test
    void findsAServerByShardAndReplica() {
        ClickHouseTestCluster cluster = builder.shards(3).replicas(2).build();

        for (int shard = 1; shard <= 3; shard++) {
            for (int replica = 1; replica <= 2; replica++) {
                ClusterNode node = cluster.node(shard, replica);
                assertEquals("ch-s" + shard + "-r" + replica, node.hostname());
                assertEquals(shard, node.shard());
                assertEquals(replica, node.replica());
            }
        }
    }

    @Test
    void connectionDetailsNeedARunningCluster() {
        ClickHouseTestCluster cluster = builder.build();
        ClusterNode node = cluster.node(1, 2);

        for (Executable call : List.<Executable>of(
                node::host, node::httpPort, node::nativePort, node::httpUrl, node::jdbcUrl, node::logs,
                node::pause, () -> node.query("SELECT 1"), () -> node.execute("SELECT 1"))) {
            IllegalStateException e = assertThrows(IllegalStateException.class, call);
            assertEquals("ch-s1-r2 isn't running. Start the cluster first.", e.getMessage());
        }
        assertThrows(IllegalStateException.class, cluster::jdbcUrl);
        assertThrows(IllegalStateException.class, cluster::awaitReplication);
        assertThrows(IllegalStateException.class, cluster::awaitDdlQueue);
        assertThrows(IllegalStateException.class, cluster::assertSchemaConsistent);
    }

    @Test
    void stoppingOrResumingAClusterThatNeverStartedDoesNothing() {
        ClickHouseTestCluster cluster = builder.build();

        assertEquals("keeper", cluster.keeper().hostname());
        assertFalse(cluster.keeper().isPaused());
        assertDoesNotThrow(cluster.keeper()::unpause);
        assertDoesNotThrow(cluster::stop);
    }
}
