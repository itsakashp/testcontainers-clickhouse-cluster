package io.github.itsakashp.clickhouse.testcluster;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Generates the XML the containers run with. Plain values in, plain strings out, so all of it is
 * tested without Docker.
 */
final class ConfigFiles {

    static final int HTTP_PORT = 8123;
    static final int NATIVE_PORT = 9000;
    static final int KEEPER_PORT = 9181;
    static final String KEEPER_HOSTNAME = "keeper";

    /** The Keeper image's own config file. Ours replaces it, so nothing of the image's is left. */
    static final String KEEPER_CONFIG_PATH = "/etc/clickhouse-keeper/keeper_config.xml";

    /** The lowest session timeout Keeper grants. The builder doesn't accept a lower one either. */
    private static final long MIN_SESSION_TIMEOUT_MS = 1_000;

    /** Keeper's own default for the highest session timeout it grants. */
    private static final long MAX_SESSION_TIMEOUT_MS = 100_000;

    /** ClickHouse's own default for a single Keeper request. */
    private static final long KEEPER_OPERATION_TIMEOUT_MS = 10_000;

    /**
     * System logs that cost disk and CPU without helping a test. {@code query_log} isn't here:
     * tests do look at it.
     */
    private static final List<String> NOISY_SYSTEM_LOGS = List.of(
            "trace_log", "text_log", "metric_log", "asynchronous_metric_log", "query_metric_log",
            "error_log", "processors_profile_log", "background_schedule_pool_log");

    private ConfigFiles() {}

    /** Which server a config is for. */
    record Server(int shard, int replica) {

        String hostname() {
            return "ch-s" + shard + "-r" + replica;
        }
    }

    // ---------------------------------------------------------------- file names

    /**
     * Path of a generated file. ClickHouse merges {@code config.d} and {@code users.d} in name
     * order and the last file wins, so this sorts after anything an image is likely to ship.
     */
    static String generatedPath(String directory) {
        return "/etc/clickhouse-server/" + directory + "/zz-testcluster-generated.xml";
    }

    /** Path of the user's file number {@code index}. Sorts after ours, in the order they were added. */
    static String userPath(String directory, int index) {
        return "/etc/clickhouse-server/" + directory
                + "/zz-testcluster-user-%04d.xml".formatted(index);
    }

    // ---------------------------------------------------------------- servers

    /** {@code config.d} file for one server. */
    static String server(
            Server self,
            List<Server> servers,
            String clusterName,
            String interserverSecret,
            Duration keeperSessionTimeout,
            int memoryLimitMb) {
        long sessionTimeoutMs = keeperSessionTimeout.toMillis();
        return """
                <clickhouse>
                    <!-- Without console logging, the container's logs are empty. -->
                    <logger>
                        <level>information</level>
                        <console>1</console>
                        <log remove="1"/>
                        <errorlog remove="1"/>
                    </logger>

                    <!-- Replace the image's entries. Since 26.12 they carry optional="true", and
                         ClickHouse only matches elements whose attributes are the same. -->
                    <listen_host remove="1"/>
                    <listen_host remove="1"/>
                    <listen_host optional="true" remove="1"/>
                    <listen_host optional="true" remove="1"/>
                    <listen_host>0.0.0.0</listen_host>
                    <http_port>%d</http_port>
                    <tcp_port>%d</tcp_port>
                    <interserver_http_port>9009</interserver_http_port>
                    <interserver_http_host>%s</interserver_http_host>

                    <!-- Longer than Java's HTTP client keeps an idle connection, so a server never
                         closes one just as the next query is sent on it. -->
                    <keep_alive_timeout>3600</keep_alive_timeout>

                    <remote_servers replace="1">
                        <%s>
                            <secret>%s</secret>
                %s
                        </%s>
                    </remote_servers>

                    <macros replace="1">
                        <cluster>%s</cluster>
                        <shard>%d</shard>
                        <replica>%s</replica>
                    </macros>

                    <!-- 26.3 only checks the session timeout after waiting operation_timeout_ms. -->
                    <zookeeper replace="1">
                        <node>
                            <host>%s</host>
                            <port>%d</port>
                        </node>
                        <session_timeout_ms>%d</session_timeout_ms>
                        <operation_timeout_ms>%d</operation_timeout_ms>
                    </zookeeper>

                    <distributed_ddl>
                        <path>/clickhouse/task_queue/ddl</path>
                    </distributed_ddl>

                    <max_server_memory_usage>%d</max_server_memory_usage>

                    <!-- Reading the whole 500 MB executable on every start is slow. -->
                    <skip_binary_checksum_checks>1</skip_binary_checksum_checks>

                %s
                </clickhouse>
                """.formatted(
                        HTTP_PORT,
                        NATIVE_PORT,
                        self.hostname(),
                        clusterName, interserverSecret, shards(servers), clusterName,
                        clusterName, self.shard(), self.hostname(),
                        KEEPER_HOSTNAME, KEEPER_PORT, sessionTimeoutMs,
                        Math.min(sessionTimeoutMs, KEEPER_OPERATION_TIMEOUT_MS),
                        memoryLimitMb * 1024L * 1024L,
                        NOISY_SYSTEM_LOGS.stream()
                                .map(log -> "    <" + log + " remove=\"1\"/>")
                                .collect(Collectors.joining("\n")));
    }

    private static String shards(List<Server> servers) {
        return servers.stream()
                .collect(Collectors.groupingBy(Server::shard, TreeMap::new, Collectors.toList()))
                .values().stream()
                .map(replicas -> """
                                    <shard>
                                        <internal_replication>true</internal_replication>
                        %s
                                    </shard>""".formatted(replicas.stream()
                                .map(ConfigFiles::replica)
                                .collect(Collectors.joining("\n"))))
                .collect(Collectors.joining("\n"));
    }

    private static String replica(Server server) {
        return "                <replica><host>%s</host><port>%d</port></replica>"
                .formatted(server.hostname(), NATIVE_PORT);
    }

    /**
     * {@code users.d} file for every server. The image's own {@code default} user has no password,
     * so it only stays usable from inside its container, where dictionaries with a local source
     * need it.
     */
    static String users(String username, String password, Duration ddlTaskTimeout) {
        String limitDefaultUser = username.equals("default") ? "" : """
                        <default>
                            <networks replace="1"><ip>::1</ip><ip>127.0.0.1</ip></networks>
                        </default>
                """;
        return """
                <clickhouse>
                    <profiles>
                        <default>
                            <distributed_ddl_task_timeout>%d</distributed_ddl_task_timeout>
                        </default>
                    </profiles>
                    <users>
                %s        <%s replace="1">
                            <!-- A hash, so the password can contain anything. -->
                            <password_sha256_hex>%s</password_sha256_hex>
                            <networks><ip>::/0</ip></networks>
                            <profile>default</profile>
                            <quota>default</quota>
                            <access_management>1</access_management>
                            <named_collection_control>1</named_collection_control>
                        </%s>
                    </users>
                </clickhouse>
                """.formatted(
                        wholeSeconds(ddlTaskTimeout), limitDefaultUser, username, sha256(password), username);
    }

    // ---------------------------------------------------------------- Keeper

    /** The Keeper's whole config file. */
    static String keeper(Duration keeperSessionTimeout) {
        return """
                <clickhouse>
                    <logger>
                        <level>information</level>
                        <console>1</console>
                    </logger>

                    <!-- Keeper only listens on loopback unless it's told otherwise. -->
                    <listen_host>0.0.0.0</listen_host>

                    <keeper_server>
                        <tcp_port>%d</tcp_port>
                        <server_id>1</server_id>
                        <log_storage_path>/var/lib/clickhouse/coordination/logs</log_storage_path>
                        <snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>

                        <coordination_settings>
                            <!-- The range Keeper grants. The servers ask for the timeout they want. -->
                            <min_session_timeout_ms>%d</min_session_timeout_ms>
                            <session_timeout_ms>%d</session_timeout_ms>
                            <!-- Nothing here has to survive a power cut. -->
                            <force_sync>false</force_sync>
                            <!-- A lone Keeper still waits this long before it elects itself. -->
                            <heart_beat_interval_ms>100</heart_beat_interval_ms>
                            <election_timeout_lower_bound_ms>200</election_timeout_lower_bound_ms>
                            <election_timeout_upper_bound_ms>400</election_timeout_upper_bound_ms>
                        </coordination_settings>

                        <raft_configuration>
                            <server>
                                <id>1</id>
                                <hostname>localhost</hostname>
                                <port>9234</port>
                            </server>
                        </raft_configuration>
                    </keeper_server>
                </clickhouse>
                """.formatted(
                        KEEPER_PORT,
                        MIN_SESSION_TIMEOUT_MS,
                        Math.max(MAX_SESSION_TIMEOUT_MS, keeperSessionTimeout.toMillis()));
    }

    // ---------------------------------------------------------------- helpers

    /** Rounds up, so a timeout is never shorter than what was asked for. */
    private static long wholeSeconds(Duration duration) {
        return duration.plusNanos(999_999_999).toSeconds();
    }

    private static String sha256(String text) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every Java runtime has SHA-256", e);
        }
    }
}
