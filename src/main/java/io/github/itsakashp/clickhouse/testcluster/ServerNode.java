package io.github.itsakashp.clickhouse.testcluster;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;

/** A ClickHouse server in the cluster. */
final class ServerNode extends ContainerMember implements ClusterNode {

    private final ConfigFiles.Server server;
    private final HttpSql http;
    private final Duration queryTimeout;

    ServerNode(
            ConfigFiles.Server server,
            String image,
            Network network,
            HttpSql http,
            Duration queryTimeout,
            Consumer<GenericContainer<?>> setup) {
        super(server.hostname(), image, network, setup);
        this.server = server;
        this.http = http;
        this.queryTimeout = queryTimeout;
    }

    @Override
    public int shard() {
        return server.shard();
    }

    @Override
    public int replica() {
        return server.replica();
    }

    @Override
    public String host() {
        requireStarted();
        return container().getHost();
    }

    @Override
    public int httpPort() {
        requireStarted();
        return container().getMappedPort(ConfigFiles.HTTP_PORT);
    }

    @Override
    public int nativePort() {
        requireStarted();
        return container().getMappedPort(ConfigFiles.NATIVE_PORT);
    }

    @Override
    public void execute(String sql) {
        query(sql);
    }

    @Override
    public String query(String sql) {
        return query(sql, queryTimeout, Map.of());
    }

    /** Like {@link #query(String)}, with its own timeout and ClickHouse settings. */
    String query(String sql, Duration timeout, Map<String, String> settings) {
        Objects.requireNonNull(sql, "sql");
        try {
            return http.run(httpUrl(), sql, timeout, settings);
        } catch (ClusterQueryException e) {
            if (e.errorCode() == ClusterQueryException.NO_ERROR_CODE && isPaused()) {
                throw new ClusterQueryException(
                        hostname(), e.errorCode(), sql, e.getMessage() + ". It's paused.", e.getCause());
            }
            throw e;
        }
    }
}
