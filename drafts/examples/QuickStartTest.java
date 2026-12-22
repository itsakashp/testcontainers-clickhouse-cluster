package example;

// region quickstart
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.github.itsakashp.clickhouse.testcluster.ClickHouseTestCluster;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class OrdersClusterTest {

    // region teaser
    @Container
    static final ClickHouseTestCluster cluster =
            ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8")
                    .shards(2)
                    .replicas(2)
                    .build(); // 4 servers + 1 Keeper, ready for ON CLUSTER DDL
    // endregion teaser

    @Test
    void distributedInsertLandsOnBothShards() {
        cluster.execute("""
                CREATE TABLE default.orders_local ON CLUSTER '{cluster}' (
                    id     UInt64,
                    amount Decimal(18, 2)
                )
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
                ORDER BY id
                """);
        cluster.execute("""
                CREATE TABLE default.orders ON CLUSTER '{cluster}' AS default.orders_local
                ENGINE = Distributed('{cluster}', default, orders_local, cityHash64(id))
                """);

        cluster.execute("INSERT INTO default.orders SELECT number, number FROM numbers(1000)");
        cluster.execute("SYSTEM FLUSH DISTRIBUTED default.orders");
        cluster.awaitReplication();

        assertEquals("1000", cluster.query("SELECT count() FROM default.orders"));
        assertEquals("2", cluster.query("SELECT uniqExact(_shard_num) FROM default.orders"));
        cluster.assertSchemaConsistent();
    }
}
// endregion quickstart
