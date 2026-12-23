package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** What a running 2x2 cluster with default settings does. Every test uses its own tables. */
@Testcontainers
class ClusterIT {

    @Container
    static final ClickHouseTestCluster cluster =
            ClickHouseTestCluster.builder(TestImages.SERVER).shards(2).replicas(2).build();

    static List<ClusterNode> nodes() {
        return cluster.nodes();
    }

    // ---------------------------------------------------------------- generated configuration

    @ParameterizedTest
    @MethodSource("nodes")
    void everyServerKnowsThisClusterAndNoOther(ClusterNode node) {
        assertEquals("""
                test_cluster\t1\t1\tch-s1-r1\t9000
                test_cluster\t1\t2\tch-s1-r2\t9000
                test_cluster\t2\t1\tch-s2-r1\t9000
                test_cluster\t2\t2\tch-s2-r2\t9000""", node.query("""
                SELECT cluster, shard_num, replica_num, host_name, port
                FROM system.clusters ORDER BY cluster, shard_num, replica_num
                """));
    }

    @ParameterizedTest
    @MethodSource("nodes")
    void everyServerHasItsOwnNameAndMacros(ClusterNode node) {
        assertEquals(
                String.join("\t", node.hostname(), "test_cluster", "" + node.shard(), node.hostname()),
                node.query("SELECT hostName(), getMacro('cluster'), getMacro('shard'), getMacro('replica')"));
    }

    @Test
    void appliesTheDocumentedDefaults() {
        assertEquals("test\t5\t" + 1024 * 1024 * 1024, cluster.query("""
                SELECT currentUser(), getSetting('distributed_ddl_task_timeout'),
                    (SELECT value FROM system.server_settings WHERE name = 'max_server_memory_usage')
                """));
        assertEquals("10000", cluster.query("SELECT session_timeout_ms FROM system.zookeeper_connection"));
    }

    @Test
    void keepsTheQueryLogButNotTheNoisyOnes() {
        cluster.execute("SELECT 'find me'");
        cluster.execute("SYSTEM FLUSH LOGS");

        assertEquals("1", cluster.query("""
                SELECT count() FROM system.query_log
                WHERE query = 'SELECT \\'find me\\'' AND type = 'QueryFinish'
                """));
        assertEquals("", cluster.query("""
                SELECT name FROM system.tables WHERE database = 'system' AND name IN
                    ('trace_log', 'text_log', 'metric_log', 'asynchronous_metric_log', 'processors_profile_log')
                """));
    }

    @ParameterizedTest
    @MethodSource("nodes")
    void containerLogsShowWhatTheServerDoes(ClusterNode node) {
        assertTrue(node.logs().contains("Ready for connections"), node::logs);
    }

    @Test
    void otherContainersReachServersByHostname() {
        try (GenericContainer<?> client = new GenericContainer<>(TestImages.SERVER)
                .withNetwork(cluster.network())
                .withCreateContainerCmdModifier(command -> command.withEntrypoint("clickhouse"))
                .withCommand("client", "--host", "ch-s2-r1", "--user", cluster.username(),
                        "--password", cluster.password(), "--query", "SELECT hostName()")
                .withStartupCheckStrategy(new OneShotStartupCheckStrategy())) {
            client.start();

            assertEquals("ch-s2-r1", client.getLogs().strip());
        }
    }

    // ---------------------------------------------------------------- queries

    @Test
    void returnsTabSeparatedTextUnlessTheQueryNamesAFormat() {
        assertEquals("1\ta\n2\tb", cluster.query("SELECT * FROM VALUES((1, 'a'), (2, 'b'))"));
        assertEquals("{\"x\":1}", cluster.query("SELECT 1 AS x FORMAT JSONEachRow"));
        assertEquals("", cluster.query("SELECT 1 WHERE 0"));
    }

    @Test
    void reportsAFailedQuery() {
        ClusterQueryException e = assertThrows(ClusterQueryException.class,
                () -> cluster.node(2, 1).query("SELECT * FROM default.nope"));

        assertEquals(60, e.errorCode()); // UNKNOWN_TABLE
        assertEquals("ch-s2-r1", e.hostname());
        assertEquals("SELECT * FROM default.nope", e.sql());
        assertTrue(e.getMessage().startsWith("Query failed on ch-s2-r1: Code: 60. DB::Exception: "),
                e::getMessage);
    }

    /** ClickHouse sends its 200 along with the first rows unless it's told to wait. */
    @Test
    void reportsAQueryThatFailsAfterItsFirstRows() {
        ClusterQueryException e = assertThrows(ClusterQueryException.class, () -> cluster.query(
                "SELECT number, throwIf(number = 2000000) FROM numbers(3000000)"));

        assertEquals(395, e.errorCode()); // FUNCTION_THROW_IF_VALUE_IS_NON_ZERO
    }

    @Test
    void reportsAnOnClusterStatementThatFailsOnOneServer() {
        cluster.node(2, 2).execute("CREATE TABLE default.already_there (id UInt64) ENGINE = Memory");

        ClusterQueryException e = assertThrows(ClusterQueryException.class, () -> cluster.execute(
                "CREATE TABLE default.already_there ON CLUSTER '{cluster}' (id UInt64) ENGINE = Memory"));

        assertEquals(57, e.errorCode()); // TABLE_ALREADY_EXISTS
        assertTrue(e.getMessage().contains("ch-s2-r2"), e::getMessage);
        cluster.awaitDdlQueue(Duration.ofSeconds(5)); // a task that failed has finished too
    }

    // ---------------------------------------------------------------- checks that have to be able to fail

    @Test
    void namesTheReplicaAndTableThatFallBehind() {
        cluster.execute("""
                CREATE TABLE default.behind ON CLUSTER '{cluster}' (id UInt64)
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
                ORDER BY id
                """);
        ClusterNode replica = cluster.node(1, 2);
        replica.execute("SYSTEM STOP FETCHES default.behind");
        try {
            cluster.execute("INSERT INTO default.behind VALUES (1)");

            AssertionError e = assertThrows(AssertionError.class,
                    () -> cluster.awaitReplication(Duration.ofSeconds(2)));

            assertEquals(2, e.getMessage().lines().count(), e::getMessage);
            assertTrue(e.getMessage().startsWith("Replication didn't catch up within 2 s:\n"
                    + "  ch-s1-r2 default.behind: 1 left in its replication queue, next is GET_PART all_0_0_0. "),
                    e::getMessage);
        } finally {
            replica.execute("SYSTEM START FETCHES default.behind");
        }

        cluster.awaitReplication();
        assertEquals("1", replica.query("SELECT count() FROM default.behind"));
    }

    @Test
    void namesATableThatOneServerIsMissing() {
        cluster.execute("CREATE DATABASE drift ON CLUSTER '{cluster}'");
        cluster.execute("CREATE TABLE drift.orders ON CLUSTER '{cluster}' (id UInt64) ENGINE = Memory");
        cluster.assertSchemaConsistent("drift");

        cluster.node(2, 1).execute("DROP TABLE drift.orders");
        AssertionError e = assertThrows(AssertionError.class, () -> cluster.assertSchemaConsistent("drift"));

        assertEquals("""
                Schema drift in cluster test_cluster: 1 difference
                  MISSING_TABLE   drift.orders on ch-s2-r1: missing, but exists on ch-s1-r1, ch-s1-r2, ch-s2-r2""",
                e.getMessage());
        cluster.execute("DROP DATABASE drift ON CLUSTER '{cluster}'");
    }

    @Test
    void aDatabaseThatNoServerHasIsAMistakeInTheTest() {
        cluster.node(2, 2).execute("CREATE DATABASE only_on_one_server");

        cluster.assertSchemaConsistent("only_on_one_server");
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> cluster.assertSchemaConsistent("only_on_one_server", "typo"));

        assertEquals("No server in " + cluster + " has a database named typo", e.getMessage());
    }
}
