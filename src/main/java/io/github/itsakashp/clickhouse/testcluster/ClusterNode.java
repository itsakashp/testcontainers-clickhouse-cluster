package io.github.itsakashp.clickhouse.testcluster;

/**
 * One ClickHouse server in the cluster.
 *
 * <p>Its {@code {shard}} macro is {@link #shard()} and its {@code {replica}} macro is
 * {@link #hostname()}, which is unique across the cluster.
 *
 * <p>Connection details ({@link #host()}, the ports and the URLs) are only available once the
 * cluster has started. Before that they throw {@link IllegalStateException}.
 */
public interface ClusterNode extends ClusterMember {

    /**
     * Shard number, 1-based. Also the value of the {@code {shard}} macro on this server.
     *
     * @return from 1 to {@link ClickHouseTestCluster#shards()}
     */
    int shard();

    /**
     * Replica number within the shard, 1-based.
     *
     * @return from 1 to {@link ClickHouseTestCluster#replicasPerShard()}
     */
    int replica();

    /**
     * Host to connect to from the test JVM.
     *
     * @return usually {@code localhost}
     */
    String host();

    /**
     * Host port mapped to the server's HTTP port, 8123.
     *
     * @return the mapped port
     */
    int httpPort();

    /**
     * Host port mapped to the server's native TCP port, 9000.
     *
     * @return the mapped port
     */
    int nativePort();

    /**
     * HTTP endpoint of this server.
     *
     * @return e.g. {@code http://localhost:32771}
     */
    default String httpUrl() {
        return "http://" + host() + ":" + httpPort();
    }

    /**
     * JDBC URL for this server's {@code default} database.
     *
     * @return e.g. {@code jdbc:clickhouse://localhost:32771/default}
     */
    default String jdbcUrl() {
        return "jdbc:clickhouse://" + host() + ":" + httpPort() + "/default";
    }

    /**
     * Runs one statement on this server over HTTP, as the cluster's user.
     *
     * @param sql a single statement
     * @throws ClusterQueryException if ClickHouse returns an error or doesn't answer within the
     *     query timeout
     */
    void execute(String sql);

    /**
     * Runs one query on this server over HTTP, as the cluster's user. A {@code FORMAT} clause in
     * the query overrides TabSeparated.
     *
     * @param sql a single query
     * @return the result as TabSeparated text, without the final newline
     * @throws ClusterQueryException if ClickHouse returns an error or doesn't answer within the
     *     query timeout
     */
    String query(String sql);
}
