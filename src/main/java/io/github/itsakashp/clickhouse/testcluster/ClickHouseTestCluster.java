package io.github.itsakashp.clickhouse.testcluster;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.lifecycle.Startable;

/**
 * A sharded, replicated ClickHouse cluster for integration tests.
 *
 * <p>Runs one ClickHouse Keeper and {@code shards * replicas} ClickHouse servers on a private
 * Docker network. Everything the servers need to work as a cluster is generated:
 * {@code remote_servers} with an inter-server secret, macros, the Keeper connection, distributed
 * DDL and a test user. {@link #start()} returns only once the cluster is usable.
 *
 * <pre>{@code
 * try (var cluster = ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8")
 *         .shards(2)
 *         .replicas(2)
 *         .build()) {
 *     cluster.start();
 *     cluster.execute("CREATE DATABASE app ON CLUSTER '{cluster}'");
 * }
 * }</pre>
 *
 * <p>It implements {@link Startable}, so Testcontainers' JUnit 5 extension manages it like any
 * container: annotate a {@code static} field with {@code @Container} and the cluster starts once
 * before the class's tests and stops after them.
 *
 * <p>In SQL, write {@code ON CLUSTER '{cluster}'}. The {@code {cluster}}, {@code {shard}} and
 * {@code {replica}} macros are defined on every server; {@link ClusterNode} describes their
 * values.
 *
 * <p>{@link #start()} and {@link #stop()} aren't thread-safe. Once the cluster has started, the
 * query, wait and schema methods can be called from several threads.
 */
public final class ClickHouseTestCluster implements Startable {

    private static final Duration DEFAULT_AWAIT_TIMEOUT = Duration.ofSeconds(30);
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

    /** ClickHouse only checks its ON CLUSTER timeout every second. The rest is for a busy machine. */
    private static final Duration DDL_TIMEOUT_DELAY = Duration.ofSeconds(2);

    private final String serverImage;
    private final int shards;
    private final int replicasPerShard;
    private final String clusterName;
    private final String username;
    private final String password;
    private final Duration startupTimeout;

    private final Network network = Network.newNetwork(); // Docker creates it when something joins
    private final List<ServerNode> servers;
    private final ContainerMember keeper;
    private final ClusterRuntime runtime;

    private ClickHouseTestCluster(Builder builder, String keeperImage) {
        this.serverImage = builder.serverImage;
        this.shards = builder.shards;
        this.replicasPerShard = builder.replicasPerShard;
        this.clusterName = builder.clusterName;
        this.username = builder.username;
        this.password = builder.password;
        this.startupTimeout = builder.startupTimeout;

        this.servers = createServers(builder);
        this.keeper = new ContainerMember(
                ConfigFiles.KEEPER_HOSTNAME, keeperImage, network, container -> container
                        .withExposedPorts(ConfigFiles.KEEPER_PORT)
                        .withCopyToContainer(
                                Transferable.of(ConfigFiles.keeper(builder.keeperSessionTimeout)),
                                ConfigFiles.KEEPER_CONFIG_PATH));
        this.runtime = new ClusterRuntime(toString(), clusterName, network, keeper, servers);
    }

    private List<ServerNode> createServers(Builder builder) {
        List<ConfigFiles.Server> topology = IntStream.rangeClosed(1, shards).boxed()
                .flatMap(shard -> IntStream.rangeClosed(1, replicasPerShard)
                        .mapToObj(replica -> new ConfigFiles.Server(shard, replica)))
                .toList();
        String interserverSecret = UUID.randomUUID().toString();
        String users = ConfigFiles.users(username, password, builder.ddlTaskTimeout);

        return topology.stream()
                .map(server -> new ServerNode(
                        server,
                        serverImage,
                        network,
                        new HttpSql(server.hostname(), username, password),
                        builder.queryTimeout,
                        container -> {
                            // Without this the image writes its own users.d file, and 26.12 only
                            // listens on loopback.
                            container.withEnv("CLICKHOUSE_SKIP_USER_SETUP", "1");
                            container.withExposedPorts(ConfigFiles.HTTP_PORT, ConfigFiles.NATIVE_PORT);
                            copyConfig(container, "config.d", builder.serverConfigs, ConfigFiles.server(
                                    server, topology, clusterName, interserverSecret,
                                    builder.keeperSessionTimeout, builder.serverMemoryLimitMb));
                            copyConfig(container, "users.d", builder.usersConfigs, users);
                        }))
                .toList();
    }

    private static void copyConfig(
            GenericContainer<?> container, String directory, List<String> userFiles, String generated) {
        container.withCopyToContainer(Transferable.of(generated), ConfigFiles.generatedPath(directory));
        for (int i = 0; i < userFiles.size(); i++) {
            container.withCopyToContainer(
                    Transferable.of(userFiles.get(i)), ConfigFiles.userPath(directory, i));
        }
    }

    /**
     * Starts configuring a cluster.
     *
     * @param serverImage ClickHouse server image. Pin a version, e.g.
     *     {@code clickhouse/clickhouse-server:26.8}
     * @return a builder with every setting at its default
     */
    public static Builder builder(String serverImage) {
        return new Builder(serverImage);
    }

    // ---------------------------------------------------------------- lifecycle

    /**
     * Starts Keeper, then every server in parallel, and blocks until the cluster is ready: every
     * server answers over HTTP, holds a Keeper session and can reach every other server through
     * {@code clusterAllReplicas}. Does nothing if the cluster is already running.
     *
     * @throws org.testcontainers.containers.ContainerLaunchException if the cluster isn't ready
     *     within the startup timeout. The message includes the logs of the servers that weren't.
     */
    @Override
    public void start() {
        runtime.start(startupTimeout);
    }

    /** Stops and removes every container and the network. Safe to call more than once. */
    @Override
    public void stop() {
        runtime.stop();
    }

    // ---------------------------------------------------------------- topology

    /**
     * Name used in {@code remote_servers} and in the {@code {cluster}} macro.
     *
     * @return the cluster name
     */
    public String clusterName() {
        return clusterName;
    }

    /**
     * Number of shards.
     *
     * @return at least 1
     */
    public int shards() {
        return shards;
    }

    /**
     * Number of replicas in each shard.
     *
     * @return at least 1
     */
    public int replicasPerShard() {
        return replicasPerShard;
    }

    /**
     * Every server, ordered by shard and then replica: s1-r1, s1-r2, s2-r1 and so on. Available
     * before {@link #start()}; connection details only after.
     *
     * @return an unmodifiable list with {@code shards() * replicasPerShard()} servers
     */
    public List<ClusterNode> nodes() {
        return List.copyOf(servers);
    }

    /**
     * The server for a shard and replica. Both numbers are 1-based, like the {@code {shard}}
     * macro.
     *
     * @param shard shard number, from 1 to {@link #shards()}
     * @param replica replica number within the shard, from 1 to {@link #replicasPerShard()}
     * @return the server
     * @throws IllegalArgumentException if either number is outside the cluster's topology
     */
    public ClusterNode node(int shard, int replica) {
        if (shard < 1 || shard > shards) {
            throw new IllegalArgumentException(
                    "shard must be between 1 and " + shards + ", got " + shard);
        }
        if (replica < 1 || replica > replicasPerShard) {
            throw new IllegalArgumentException(
                    "replica must be between 1 and " + replicasPerShard + ", got " + replica);
        }
        return servers.get((shard - 1) * replicasPerShard + replica - 1);
    }

    /**
     * The Keeper container. Pause it to see how your code behaves when replicated tables lose
     * Keeper and turn read-only, which happens once the
     * {@linkplain Builder#keeperSessionTimeout(Duration) session times out}.
     *
     * <p>A {@code SELECT} still works then. An {@code INSERT} keeps retrying, by default for longer
     * than the query timeout, so the call times out but the rows still arrive once Keeper is back.
     * With {@code SETTINGS insert_keeper_max_retries = 0} it fails with
     * {@link ClusterQueryException#TABLE_IS_READ_ONLY}, or with
     * {@link ClusterQueryException#KEEPER_EXCEPTION} if it was sent before the session timed out.
     *
     * @return the Keeper, with hostname {@code keeper}
     */
    public ClusterMember keeper() {
        return keeper;
    }

    /**
     * The cluster's Docker network. Containers you attach to it (your app, Kafka, a proxy) can
     * reach every server by its {@link ClusterNode#hostname() hostname}.
     *
     * @return the network
     */
    public Network network() {
        return network;
    }

    // ---------------------------------------------------------------- connecting and querying

    /**
     * JDBC URL of the entry server (shard 1, replica 1). Same as {@code node(1, 1).jdbcUrl()}.
     *
     * @return a URL such as {@code jdbc:clickhouse://localhost:32771/default}
     */
    public String jdbcUrl() {
        return node(1, 1).jdbcUrl();
    }

    /**
     * User created on every server. The library's own queries use it too.
     *
     * @return the user name
     */
    public String username() {
        return username;
    }

    /**
     * Password of {@link #username()}.
     *
     * @return the password, possibly empty
     */
    public String password() {
        return password;
    }

    /**
     * Runs one statement on the entry server (shard 1, replica 1).
     *
     * @param sql a single statement
     * @throws ClusterQueryException if ClickHouse returns an error or doesn't answer in time
     * @see ClusterNode#execute(String)
     */
    public void execute(String sql) {
        node(1, 1).execute(sql);
    }

    /**
     * Runs one query on the entry server (shard 1, replica 1).
     *
     * @param sql a single query
     * @return the result as TabSeparated text, without the final newline
     * @throws ClusterQueryException if ClickHouse returns an error or doesn't answer in time
     * @see ClusterNode#query(String)
     */
    public String query(String sql) {
        return node(1, 1).query(sql);
    }

    // ---------------------------------------------------------------- waiting

    /** {@link #awaitReplication(Duration)} with a 30 second timeout. */
    public void awaitReplication() {
        awaitReplication(DEFAULT_AWAIT_TIMEOUT);
    }

    /**
     * Blocks until every replica of every replicated table has caught up with its replication
     * log, so every replica returns the same rows.
     *
     * @param timeout how long to wait
     * @throws AssertionError if replication hasn't caught up in time. The message names the
     *     replicas and tables that are still behind.
     */
    public void awaitReplication(Duration timeout) {
        requirePositive(timeout, "timeout");
        failIfAny(ReplicationWait.await(servers, timeout),
                "Replication didn't catch up within " + Deadline.format(timeout));
    }

    /** {@link #awaitDdlQueue(Duration)} with a 30 second timeout. */
    public void awaitDdlQueue() {
        awaitDdlQueue(DEFAULT_AWAIT_TIMEOUT);
    }

    /**
     * Blocks until every {@code ON CLUSTER} task has finished on every server, including servers
     * that were paused when the task was created. A task that failed counts as finished.
     *
     * @param timeout how long to wait
     * @throws AssertionError if tasks are still unfinished in time. The message lists them and
     *     the servers that haven't finished them.
     */
    public void awaitDdlQueue(Duration timeout) {
        requirePositive(timeout, "timeout");
        failIfAny(DdlQueueWait.await(servers, timeout),
                "ON CLUSTER tasks didn't finish within " + Deadline.format(timeout));
    }

    /** Also names the members that are paused, because that's the usual reason. */
    private void failIfAny(List<String> problems, String summary) {
        if (problems.isEmpty()) {
            return;
        }
        String paused = Stream.concat(servers.stream(), Stream.of(keeper))
                .filter(ContainerMember::isPaused)
                .map(ContainerMember::hostname)
                .collect(Collectors.joining(", "));
        throw new AssertionError(summary + (paused.isEmpty() ? "" : " (paused: " + paused + ")")
                + ":\n  " + String.join("\n  ", problems));
    }

    // ---------------------------------------------------------------- schema

    /**
     * Compares table definitions across every server:
     *
     * <ul>
     *   <li>which tables exist, with their engines and comments. For a {@code Distributed} table, also
     *       its cluster, target table and sharding key
     *   <li>sorting, partition, primary and sampling keys, TTLs and settings
     *   <li>columns, with their positions, types, defaults, codecs and comments
     *   <li>data-skipping indexes, projections and constraints
     *   <li>the queries of views and materialized views
     * </ul>
     *
     * <p>Anything else isn't compared, such as the arguments of other engines, TTLs of single columns
     * and the {@code TO} table of a materialized view.
     *
     * @param databases databases to compare. None means every database except {@code system},
     *     {@code information_schema} and {@code INFORMATION_SCHEMA}.
     * @return the differences found, if any
     * @throws IllegalArgumentException if no server has one of the given databases
     */
    public SchemaReport schemaReport(String... databases) {
        List<String> names = List.of(databases);
        Set<String> notFound = new LinkedHashSet<>(names);
        var schemas = new LinkedHashMap<String, Map<SchemaComparison.TableName, SchemaComparison.Table>>();
        for (ServerNode server : servers) {
            schemas.put(server.hostname(), SchemaReader.read(server, names));
            if (!notFound.isEmpty()) {
                notFound.removeAll(SchemaReader.databases(server));
            }
        }
        if (!notFound.isEmpty()) {
            throw new IllegalArgumentException(
                    "No server in " + this + " has a database named " + String.join(" or ", notFound));
        }
        return new SchemaReport(clusterName, SchemaComparison.compare(schemas));
    }

    /**
     * Fails if any server's table definitions differ from the others'.
     * {@link #schemaReport(String...)} says what is compared.
     *
     * <p>Replicas apply an {@code ALTER} of a replicated table one after the other. Call
     * {@link #awaitReplication()} first if a replica may be behind, e.g. because it was paused.
     *
     * <p>ClickHouse doesn't replicate an {@code ALTER} that only changes settings or comments. Without
     * {@code ON CLUSTER}, it stays on the server it ran on, even for a replicated table.
     *
     * @param databases databases to compare. None means every non-system database.
     * @throws AssertionError with the {@link SchemaReport} as its message
     * @throws IllegalArgumentException if no server has one of the given databases
     */
    public void assertSchemaConsistent(String... databases) {
        SchemaReport report = schemaReport(databases);
        if (!report.isConsistent()) {
            throw new AssertionError(report.toString());
        }
    }

    @Override
    public String toString() {
        return "ClickHouseTestCluster[" + clusterName + ": " + shards + " shard(s) x "
                + replicasPerShard + " replica(s), " + serverImage + "]";
    }

    // ---------------------------------------------------------------- builder

    /** Configures a {@link ClickHouseTestCluster}. Every setting has a default. */
    public static final class Builder {

        private final String serverImage;
        private String keeperImage;
        private int shards = 1;
        private int replicasPerShard = 2;
        private String clusterName = "test_cluster";
        private String username = "test";
        private String password = "test";
        private Duration ddlTaskTimeout = Duration.ofSeconds(5);
        private Duration keeperSessionTimeout = Duration.ofSeconds(10);
        private int serverMemoryLimitMb = 1024;
        private Duration queryTimeout = Duration.ofSeconds(30);
        private Duration startupTimeout = Duration.ofMinutes(2);
        private final List<String> serverConfigs = new ArrayList<>();
        private final List<String> usersConfigs = new ArrayList<>();

        private Builder(String serverImage) {
            this.serverImage = requireText(serverImage, "serverImage");
        }

        /**
         * Number of shards. Default: 1.
         *
         * @param shards at least 1
         * @return this builder
         */
        public Builder shards(int shards) {
            this.shards = requireAtLeast(1, shards, "shards");
            return this;
        }

        /**
         * Replicas in each shard. Default: 2.
         *
         * @param replicasPerShard at least 1
         * @return this builder
         */
        public Builder replicas(int replicasPerShard) {
            this.replicasPerShard = requireAtLeast(1, replicasPerShard, "replicas");
            return this;
        }

        /**
         * Name used in {@code remote_servers} and in the {@code {cluster}} macro.
         * Default: {@code test_cluster}.
         *
         * @param clusterName letters, digits and underscores, not starting with a digit
         * @return this builder
         */
        public Builder clusterName(String clusterName) {
            this.clusterName = requireIdentifier(clusterName, "clusterName");
            return this;
        }

        /**
         * User created on every server and used by the library's own queries.
         * Default: {@code test} / {@code test}.
         *
         * @param username letters, digits and underscores, not starting with a digit
         * @param password any password, including an empty one
         * @return this builder
         */
        public Builder credentials(String username, String password) {
            this.username = requireIdentifier(username, "username");
            this.password = Objects.requireNonNull(password, "password");
            return this;
        }

        /**
         * Keeper image. By default it's {@code clickhouse/clickhouse-keeper} with the server
         * image's tag, so {@code clickhouse/clickhouse-server:26.8} gets
         * {@code clickhouse/clickhouse-keeper:26.8}. Set it when the server image isn't a
         * {@code clickhouse-server} image or is pinned by digest.
         *
         * @param keeperImage a ClickHouse Keeper image
         * @return this builder
         */
        public Builder keeperImage(String keeperImage) {
            this.keeperImage = requireText(keeperImage, "keeperImage");
            return this;
        }

        /**
         * How long an {@code ON CLUSTER} statement waits for every server before it fails with
         * {@link ClusterQueryException#TIMEOUT_EXCEEDED}. Sets
         * {@code distributed_ddl_task_timeout}, rounded up to whole seconds. Default: 5 seconds
         * (ClickHouse's own default is 180).
         *
         * @param timeout at least 1 second
         * @return this builder
         */
        public Builder ddlTaskTimeout(Duration timeout) {
            this.ddlTaskTimeout = requireAtLeast(Duration.ofSeconds(1), timeout, "ddlTaskTimeout");
            return this;
        }

        /**
         * Keeper session timeout. The lower it is, the sooner servers notice that Keeper is gone
         * and replicated tables turn read-only. Default: 10 seconds.
         *
         * @param timeout at least 1 second
         * @return this builder
         */
        public Builder keeperSessionTimeout(Duration timeout) {
            this.keeperSessionTimeout =
                    requireAtLeast(Duration.ofSeconds(1), timeout, "keeperSessionTimeout");
            return this;
        }

        /**
         * ClickHouse's memory limit on each server ({@code max_server_memory_usage}).
         * Default: 1024 MiB.
         *
         * @param megabytes at least 512. With 256, a server may never become ready
         * @return this builder
         */
        public Builder serverMemoryLimitMb(int megabytes) {
            this.serverMemoryLimitMb = requireAtLeast(512, megabytes, "serverMemoryLimitMb");
            return this;
        }

        /**
         * Timeout for each query the library sends, so a paused server fails the call instead of
         * hanging it. Default: 30 seconds.
         *
         * @param timeout at least 2 seconds longer than {@link #ddlTaskTimeout(Duration)}, because
         *     ClickHouse can report that timeout more than a second late
         * @return this builder
         */
        public Builder queryTimeout(Duration timeout) {
            this.queryTimeout = requirePositive(timeout, "queryTimeout");
            return this;
        }

        /**
         * How long {@link ClickHouseTestCluster#start()} waits for the cluster to be ready.
         * Default: 2 minutes.
         *
         * @param timeout a positive duration
         * @return this builder
         */
        public Builder startupTimeout(Duration timeout) {
            this.startupTimeout = requirePositive(timeout, "startupTimeout");
            return this;
        }

        /**
         * Adds a file to {@code config.d} on every server. Files you add are applied after the
         * generated configuration, in the order you add them, so they win on conflicts.
         *
         * @param xml a whole {@code <clickhouse>...</clickhouse>} document
         * @return this builder
         */
        public Builder serverConfig(String xml) {
            serverConfigs.add(requireClickHouseXml(xml, "serverConfig"));
            return this;
        }

        /**
         * Adds a file to {@code users.d} on every server. Works like
         * {@link #serverConfig(String)}.
         *
         * @param xml a whole {@code <clickhouse>...</clickhouse>} document
         * @return this builder
         */
        public Builder usersConfig(String xml) {
            usersConfigs.add(requireClickHouseXml(xml, "usersConfig"));
            return this;
        }

        /**
         * Creates the cluster without starting it.
         *
         * @return a cluster that isn't running yet
         * @throws IllegalStateException if no Keeper image was set and none can be derived from
         *     the server image, or if the {@linkplain #queryTimeout(Duration) query timeout} is
         *     less than 2 seconds longer than the {@linkplain #ddlTaskTimeout(Duration) ON CLUSTER
         *     timeout}
         */
        public ClickHouseTestCluster build() {
            String keeper = keeperImage != null ? keeperImage : deriveKeeperImage(serverImage);
            Duration shortest = Duration.ofSeconds(ConfigFiles.wholeSeconds(ddlTaskTimeout)).plus(DDL_TIMEOUT_DELAY);
            if (queryTimeout.compareTo(shortest) < 0) {
                throw new IllegalStateException("queryTimeout must be at least " + shortest
                        + " when ddlTaskTimeout is " + ddlTaskTimeout + ", got " + queryTimeout
                        + ". Otherwise an ON CLUSTER statement can fail without ClickHouse's error.");
            }
            return new ClickHouseTestCluster(this, keeper);
        }
    }

    // ---------------------------------------------------------------- helpers

    /** {@code [registry/]namespace/clickhouse-server[:tag]} becomes the same with clickhouse-keeper. */
    static String deriveKeeperImage(String serverImage) {
        if (serverImage.contains("@")) {
            throw new IllegalStateException("Can't derive a Keeper image from the digest-pinned "
                    + "image '" + serverImage + "'. Call keeperImage(...).");
        }
        int slash = serverImage.lastIndexOf('/');
        int colon = serverImage.lastIndexOf(':');
        boolean hasTag = colon > slash;
        String repository = hasTag ? serverImage.substring(0, colon) : serverImage;
        String tag = hasTag ? serverImage.substring(colon) : "";
        String name = repository.substring(repository.lastIndexOf('/') + 1);
        if (!name.equals("clickhouse-server")) {
            throw new IllegalStateException("Can't derive a Keeper image from '" + serverImage
                    + "'. Call keeperImage(...), e.g. keeperImage(\"clickhouse/clickhouse-keeper:26.8\").");
        }
        String prefix = repository.substring(0, repository.length() - name.length());
        return prefix + "clickhouse-keeper" + tag;
    }

    private static String requireText(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    private static String requireIdentifier(String value, String name) {
        Objects.requireNonNull(value, name);
        if (!IDENTIFIER.matcher(value).matches()) {
            throw new IllegalArgumentException(name + " must contain only letters, digits and "
                    + "underscores and must not start with a digit, got '" + value + "'");
        }
        return value;
    }

    private static int requireAtLeast(int min, int value, String name) {
        if (value < min) {
            throw new IllegalArgumentException(name + " must be at least " + min + ", got " + value);
        }
        return value;
    }

    private static Duration requireAtLeast(Duration min, Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.compareTo(min) < 0) {
            throw new IllegalArgumentException(name + " must be at least " + min + ", got " + value);
        }
        return value;
    }

    private static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive, got " + value);
        }
        return value;
    }

    private static String requireClickHouseXml(String xml, String name) {
        requireText(xml, name);
        if (!xml.contains("<clickhouse")) {
            throw new IllegalArgumentException(
                    name + " must be a whole <clickhouse>...</clickhouse> document");
        }
        return xml;
    }
}
