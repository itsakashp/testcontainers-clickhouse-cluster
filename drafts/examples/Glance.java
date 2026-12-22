package example;

import io.github.itsakashp.clickhouse.testcluster.ClickHouseTestCluster;

class Glance {

    void glance() {
        String sql = "SELECT 1";
        // region glance
        var cluster = ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8")
                .shards(2).replicas(2)          // 4 servers + 1 Keeper
                .build();

        cluster.start();                        // or let @Container do it
        cluster.jdbcUrl();                      // entry server: shard 1, replica 1
        cluster.execute(sql);                   // run a statement on the entry server
        cluster.query(sql);                     // run a query, get TabSeparated text back
        cluster.node(2, 1).query(sql);          // any server, by shard and replica (1-based)
        cluster.nodes();                        // every server: s1-r1, s1-r2, s2-r1, ...
        cluster.node(2, 2).pause();             // freeze a server; unpause() resumes it
        cluster.keeper().pause();               // freeze Keeper
        cluster.awaitReplication();             // wait until every replica has caught up
        cluster.awaitDdlQueue();                // wait until every ON CLUSTER task has finished
        cluster.assertSchemaConsistent();       // same tables and columns on every server
        cluster.network();                      // attach your own containers
        cluster.stop();
        // endregion glance
    }
}
