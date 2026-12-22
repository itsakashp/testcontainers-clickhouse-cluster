package io.github.itsakashp.clickhouse.testcluster;

import java.time.Duration;
import java.util.List;

/** Exercises everything in the API draft that doesn't need Docker. Run with -ea. */
public class BuilderCheck {

    interface Action {
        void run() throws Throwable;
    }

    static int passed = 0;

    public static void main(String[] args) {
        // Defaults
        var c = ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8").build();
        eq("test_cluster", c.clusterName());
        eq(1, c.shards());
        eq(2, c.replicasPerShard());
        eq("test", c.username());
        eq("test", c.password());
        eq("ClickHouseTestCluster[test_cluster: 1 shard(s) x 2 replica(s), clickhouse/clickhouse-server:26.8]",
                c.toString());

        // Custom settings
        var c2 = ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.3")
                .shards(2).replicas(3).clusterName("orders").credentials("app", "")
                .ddlTaskTimeout(Duration.ofSeconds(1)).keeperSessionTimeout(Duration.ofSeconds(3))
                .serverMemoryLimitMb(256).queryTimeout(Duration.ofMillis(500))
                .startupTimeout(Duration.ofMinutes(5))
                .serverConfig("<clickhouse><logger><level>warning</level></logger></clickhouse>")
                .usersConfig("<clickhouse/>")
                .build();
        eq("orders", c2.clusterName());
        eq(2, c2.shards());
        eq(3, c2.replicasPerShard());
        eq("app", c2.username());
        eq("", c2.password());

        // Validation
        var b = ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8");
        expect(NullPointerException.class, () -> ClickHouseTestCluster.builder(null));
        expect(IllegalArgumentException.class, () -> ClickHouseTestCluster.builder("  "));
        expect(IllegalArgumentException.class, () -> b.shards(0));
        expect(IllegalArgumentException.class, () -> b.replicas(0));
        expect(IllegalArgumentException.class, () -> b.clusterName("test-cluster"));
        expect(IllegalArgumentException.class, () -> b.clusterName("1cluster"));
        expect(NullPointerException.class, () -> b.clusterName(null));
        expect(IllegalArgumentException.class, () -> b.credentials("bad user", "x"));
        expect(NullPointerException.class, () -> b.credentials("ok", null));
        expect(IllegalArgumentException.class, () -> b.ddlTaskTimeout(Duration.ofMillis(999)));
        expect(NullPointerException.class, () -> b.ddlTaskTimeout(null));
        expect(IllegalArgumentException.class, () -> b.keeperSessionTimeout(Duration.ZERO));
        expect(IllegalArgumentException.class, () -> b.serverMemoryLimitMb(255));
        expect(IllegalArgumentException.class, () -> b.queryTimeout(Duration.ofSeconds(-1)));
        expect(IllegalArgumentException.class, () -> b.startupTimeout(Duration.ZERO));
        expect(IllegalArgumentException.class, () -> b.serverConfig("<yandex/>"));
        expect(IllegalArgumentException.class, () -> b.usersConfig(""));
        expect(IllegalArgumentException.class, () -> b.keeperImage(" "));

        // Keeper image derivation
        eq("clickhouse/clickhouse-keeper:26.8",
                ClickHouseTestCluster.deriveKeeperImage("clickhouse/clickhouse-server:26.8"));
        eq("clickhouse/clickhouse-keeper:26.8-alpine",
                ClickHouseTestCluster.deriveKeeperImage("clickhouse/clickhouse-server:26.8-alpine"));
        eq("clickhouse/clickhouse-keeper",
                ClickHouseTestCluster.deriveKeeperImage("clickhouse/clickhouse-server"));
        eq("registry.local:5000/clickhouse/clickhouse-keeper:26.3",
                ClickHouseTestCluster.deriveKeeperImage("registry.local:5000/clickhouse/clickhouse-server:26.3"));
        eq("registry.local:5000/clickhouse/clickhouse-keeper",
                ClickHouseTestCluster.deriveKeeperImage("registry.local:5000/clickhouse/clickhouse-server"));
        expect(IllegalStateException.class,
                () -> ClickHouseTestCluster.deriveKeeperImage("clickhouse:26.8"));
        expect(IllegalStateException.class,
                () -> ClickHouseTestCluster.deriveKeeperImage("clickhouse/clickhouse-server@sha256:abc"));
        expect(IllegalStateException.class,
                () -> ClickHouseTestCluster.builder("clickhouse:26.8").build());
        ClickHouseTestCluster.builder("clickhouse:26.8").keeperImage("clickhouse/clickhouse-keeper:26.8").build();
        passed++;

        // node() range checks run before the runtime part
        var c3 = ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8").shards(2).replicas(2).build();
        expect(IllegalArgumentException.class, () -> c3.node(0, 1));
        expect(IllegalArgumentException.class, () -> c3.node(3, 1));
        expect(IllegalArgumentException.class, () -> c3.node(1, 0));
        expect(IllegalArgumentException.class, () -> c3.node(1, 3));
        expect(UnsupportedOperationException.class, () -> c3.node(2, 2));
        expect(IllegalArgumentException.class, () -> c3.awaitReplication(Duration.ZERO));
        expect(NullPointerException.class, () -> c3.awaitDdlQueue(null));
        expect(UnsupportedOperationException.class, c3::start);

        // SchemaReport
        var clean = new SchemaReport("test_cluster", List.of());
        check(clean.isConsistent(), "empty report is consistent");
        eq("No schema drift in cluster test_cluster", clean.toString());
        var drift = new SchemaReport("test_cluster", List.of(
                new SchemaReport.Difference(SchemaReport.Kind.MISSING_TABLE, "default", "orders_local",
                        List.of("ch-s2-r2"), "missing"),
                new SchemaReport.Difference(SchemaReport.Kind.COLUMN_MISMATCH, "default", "audit",
                        List.of("ch-s1-r1", "ch-s1-r2"), "column note is missing")));
        check(!drift.isConsistent(), "drift report is inconsistent");
        eq("audit", drift.differences().get(0).table()); // sorted by database, then table
        expect(UnsupportedOperationException.class, () -> drift.differences().clear());
        eq("Schema drift in cluster test_cluster: 2 differences\n"
                + "  COLUMN_MISMATCH default.audit on ch-s1-r1, ch-s1-r2: column note is missing\n"
                + "  MISSING_TABLE   default.orders_local on ch-s2-r2: missing", drift.toString());
        expect(NullPointerException.class, () -> new SchemaReport.Difference(
                null, "db", "t", List.of(), "x"));

        // ClusterQueryException
        var e = new ClusterQueryException("ch-s1-r1", ClusterQueryException.TIMEOUT_EXCEEDED,
                "ALTER TABLE t ON CLUSTER '{cluster}' ADD COLUMN c String", "timed out", null);
        eq("ch-s1-r1", e.hostname());
        eq(159, e.errorCode());
        eq("timed out", e.getMessage());

        System.out.println("BuilderCheck: " + passed + " checks passed");
        System.out.println();
        System.out.println(drift);
    }

    static void eq(Object expected, Object actual) {
        if (!expected.equals(actual)) {
            throw new AssertionError("expected <" + expected + "> but was <" + actual + ">");
        }
        passed++;
    }

    static void check(boolean condition, String what) {
        if (!condition) {
            throw new AssertionError(what);
        }
        passed++;
    }

    static void expect(Class<? extends Throwable> type, Action action) {
        try {
            action.run();
        } catch (Throwable t) {
            if (!type.isInstance(t)) {
                throw new AssertionError("expected " + type.getSimpleName() + " but got " + t, t);
            }
            passed++;
            return;
        }
        throw new AssertionError("expected " + type.getSimpleName() + " but nothing was thrown");
    }
}
