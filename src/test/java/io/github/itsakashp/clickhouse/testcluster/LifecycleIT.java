package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.dockerjava.api.DockerClient;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.ContainerLaunchException;
import org.testcontainers.images.builder.Transferable;

/** Starting, stopping and failing to start. Nothing may stay behind in Docker. */
class LifecycleIT {

    private final Set<String> before = inDocker();

    @AfterEach
    void leavesNothingBehind() {
        assertEquals(before, inDocker());
    }

    @Test
    void aSingleServerIsAClusterToo() {
        try (ClickHouseTestCluster cluster =
                ClickHouseTestCluster.builder(TestImages.SERVER).shards(1).replicas(1).build()) {
            cluster.start();

            cluster.execute("""
                    CREATE TABLE default.t ON CLUSTER '{cluster}' (id UInt64)
                    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
                    ORDER BY id
                    """);
            cluster.execute("INSERT INTO default.t VALUES (1)");
            cluster.awaitReplication();

            assertEquals("1", cluster.query("SELECT count() FROM clusterAllReplicas('{cluster}', default.t)"));
            cluster.assertSchemaConsistent();
        }
    }

    /** The image has a default user of its own, so this one is configured differently. */
    @Test
    void startsAndStopsRepeatedlyWithTheDefaultUserAndNoPassword() {
        ClickHouseTestCluster cluster = ClickHouseTestCluster.builder(TestImages.SERVER)
                .shards(1).replicas(1).credentials("default", "").build();
        try {
            cluster.start();
            String container = cluster.node(1, 1).container().getContainerId();
            cluster.start();
            assertEquals(container, cluster.node(1, 1).container().getContainerId());
            assertEquals("default", cluster.query("SELECT currentUser()"));

            cluster.stop();
            cluster.stop();
            assertEquals(before, inDocker());
            assertThrows(IllegalStateException.class, () -> cluster.query("SELECT 1"));

            cluster.start();
            assertEquals("1", cluster.query("SELECT 1"));
        } finally {
            cluster.stop();
        }
    }

    @Test
    void stopsWhileAServerAndKeeperArePaused() {
        ClickHouseTestCluster cluster =
                ClickHouseTestCluster.builder(TestImages.SERVER).shards(1).replicas(2).build();
        ClusterNode replica = cluster.node(1, 2);
        try {
            cluster.start();
            replica.pause();
            cluster.keeper().pause();

            assertTimeout(Duration.ofSeconds(20), cluster::stop);
            assertEquals(before, inDocker());
        } finally {
            // Safe in a finally block even after stop()
            replica.unpause();
            cluster.keeper().unpause();
            cluster.stop();
        }
        assertFalse(replica.isPaused());
    }

    @Test
    void saysAtOnceWhichServerDiedAndWhy() {
        ClickHouseTestCluster cluster =
                ClickHouseTestCluster.builder(TestImages.SERVER).shards(1).replicas(2).build();
        addConfig(cluster.node(1, 2), "<clickhouse><not_closed></clickhouse>");

        // Well before the startup timeout, which is 2 minutes
        ContainerLaunchException e = assertTimeout(Duration.ofMinutes(1),
                () -> assertThrows(ContainerLaunchException.class, cluster::start));

        assertTrue(e.getMessage().contains("\n  ch-s1-r2: exited with code "), e::getMessage);
        assertTrue(e.getMessage().contains("log lines of ch-s1-r2:\n"), e::getMessage);
        assertTrue(e.getMessage().contains("zzz-only-here.xml"), e::getMessage); // from the server's log
    }

    @Test
    void saysWhoWasNotReadyInTime() {
        ClickHouseTestCluster cluster = ClickHouseTestCluster.builder(TestImages.SERVER)
                .shards(1).replicas(2).startupTimeout(Duration.ofSeconds(10)).build();
        // Runs fine, but neither we nor the other server can reach it
        addConfig(cluster.node(1, 2), "<clickhouse><listen_host>127.0.0.1</listen_host></clickhouse>");

        ContainerLaunchException e = assertThrows(ContainerLaunchException.class, cluster::start);

        assertTrue(e.getMessage().startsWith(cluster + " wasn't ready after 1"), e::getMessage);
        for (ClusterNode node : cluster.nodes()) {
            assertTrue(e.getMessage().contains("\n  " + node.hostname() + ": "), e::getMessage);
            assertTrue(e.getMessage().contains("log lines of " + node.hostname() + ":\n"), e::getMessage);
        }
    }

    private static void addConfig(ClusterNode node, String xml) {
        node.container().withCopyToContainer(
                Transferable.of(xml), "/etc/clickhouse-server/config.d/zzz-only-here.xml");
    }

    /** Every container and network of this test run, except the one that cleans up after crashes. */
    private static Set<String> inDocker() {
        DockerClient docker = DockerClientFactory.instance().client();
        String session = DockerClientFactory.SESSION_ID;
        Set<String> found = new TreeSet<>();
        docker.listContainersCmd().withShowAll(true)
                .withLabelFilter(Map.of(DockerClientFactory.TESTCONTAINERS_SESSION_ID_LABEL, session)).exec()
                .forEach(container -> found.add("container " + container.getImage() + " " + container.getId()));
        docker.listNetworksCmd().exec().stream()
                .filter(network -> session.equals(
                        network.getLabels().get(DockerClientFactory.TESTCONTAINERS_SESSION_ID_LABEL)))
                .forEach(network -> found.add("network " + network.getId()));
        return found;
    }
}
