package example;

import io.github.itsakashp.clickhouse.testcluster.ClickHouseTestCluster;

// region suite
public abstract class ClusterTestBase {

    protected static final ClickHouseTestCluster CLUSTER =
            ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8")
                    .shards(2)
                    .replicas(2)
                    .build();

    static {
        CLUSTER.start(); // once per JVM; Testcontainers removes the containers when the JVM exits
    }
}
// endregion suite
