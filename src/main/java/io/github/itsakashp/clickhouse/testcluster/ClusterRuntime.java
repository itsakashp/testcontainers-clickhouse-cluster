package io.github.itsakashp.clickhouse.testcluster;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.testcontainers.containers.ContainerLaunchException;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;

/** Starts the cluster's containers, decides when it's usable, and removes everything again. */
final class ClusterRuntime {

    /** A healthy member answers a readiness check in milliseconds. */
    private static final Duration CHECK_TIMEOUT = Duration.ofSeconds(5);

    private static final int LOG_LINES_IN_FAILURE = 60;

    private final String description;
    private final String clusterName;
    private final Network network;
    private final ContainerMember keeper;
    private final List<ServerNode> servers;
    private volatile boolean started;

    ClusterRuntime(
            String description,
            String clusterName,
            Network network,
            ContainerMember keeper,
            List<ServerNode> servers) {
        this.description = description;
        this.clusterName = clusterName;
        this.network = network;
        this.keeper = keeper;
        this.servers = servers;
    }

    void start(Duration timeout) {
        if (started) {
            return;
        }
        pullImages();
        Deadline deadline = Deadline.after(timeout);
        try {
            startKeeper(deadline);
            startServers(deadline);
            started = true;
        } catch (Throwable e) {
            // JUnit doesn't stop a container whose start() failed, so nobody else will clean up.
            try {
                stop();
            } catch (RuntimeException cleanup) {
                e.addSuppressed(cleanup);
            }
            throw e;
        }
    }

    /** Before the startup timeout begins: a slow registry isn't a cluster that won't start. */
    private void pullImages() {
        Parallel.forEach(List.of(keeper, servers.get(0)), member -> member.container().getDockerImageName());
    }

    /**
     * Keeper has to serve requests before any server starts. A server that can't reach it on the
     * first try waits 5 seconds before it looks at the {@code ON CLUSTER} queue again.
     */
    private void startKeeper(Deadline deadline) {
        String problem = startAndAwait(keeper, this::keeperProblem, deadline, new AtomicBoolean());
        if (problem != null) {
            throw notReady(Map.of(keeper, problem), deadline);
        }
    }

    private void startServers(Deadline deadline) {
        AtomicBoolean hopeless = new AtomicBoolean();
        List<String> results = Parallel.map(servers, server ->
                startAndAwait(server, () -> serverProblem(server), deadline, hopeless));

        Map<ContainerMember, String> problems = new LinkedHashMap<>();
        for (int i = 0; i < servers.size(); i++) {
            if (results.get(i) != null) {
                problems.put(servers.get(i), results.get(i));
            }
        }
        if (!problems.isEmpty()) {
            throw notReady(problems, deadline);
        }
    }

    // ---------------------------------------------------------------- readiness

    /**
     * Starts a member and polls until {@code check} finds no problem.
     *
     * @param hopeless shared by members that need each other. Set when one of them is gone for
     *     good, so the others don't wait for it until the deadline.
     * @return null once the member is ready, otherwise what's still wrong with it
     */
    private static String startAndAwait(
            ContainerMember member, Supplier<String> check, Deadline deadline, AtomicBoolean hopeless) {
        try {
            member.container().start();
        } catch (RuntimeException e) {
            hopeless.set(true);
            throw e;
        }
        while (true) {
            String problem = check.get();
            if (problem == null) {
                return null;
            }
            GenericContainer<?> container = member.container();
            if (!container.isRunning()) {
                hopeless.set(true);
                return "exited with code " + container.getCurrentContainerInfo().getState().getExitCodeLong();
            }
            if (deadline.hasPassed() || hopeless.get()) {
                return problem;
            }
            try {
                deadline.awaitNextPoll();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return "interrupted while waiting: " + problem;
            }
        }
    }

    /** Asks Keeper for its status. It only reports a mode once it's serving requests. */
    private String keeperProblem() {
        GenericContainer<?> container = keeper.container();
        int timeoutMs = Math.toIntExact(CHECK_TIMEOUT.toMillis());
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(
                    container.getHost(), container.getMappedPort(ConfigFiles.KEEPER_PORT)), timeoutMs);
            socket.setSoTimeout(timeoutMs);
            socket.getOutputStream().write("srvr".getBytes(StandardCharsets.US_ASCII));
            String status = new String(socket.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            return status.contains("Mode: ") ? null : "isn't serving requests: " + status.strip();
        } catch (IOException e) {
            return "can't be reached: " + e;
        }
    }

    /** A server is ready when it can query every server and read from Keeper. */
    private String serverProblem(ServerNode server) {
        try {
            String visible = server.query(
                    "SELECT count() FROM clusterAllReplicas('" + clusterName + "', system.one)",
                    CHECK_TIMEOUT, Map.of("skip_unavailable_shards", "0"));
            if (!visible.equals(String.valueOf(servers.size()))) {
                return "reaches " + visible + " of " + servers.size() + " servers";
            }
            server.query("SELECT count() FROM system.zookeeper WHERE path = '/'", CHECK_TIMEOUT, Map.of());
            return null;
        } catch (ClusterQueryException e) {
            return e.getMessage();
        }
    }

    private ContainerLaunchException notReady(Map<ContainerMember, String> problems, Deadline deadline) {
        StringBuilder message = new StringBuilder(description)
                .append(" wasn't ready after ").append(Deadline.format(deadline.elapsed())).append(':');
        problems.forEach((member, problem) ->
                message.append("\n  ").append(member.hostname()).append(": ").append(problem));
        problems.keySet().forEach(member -> message.append("\n\n").append(lastLogLines(member)));
        return new ContainerLaunchException(message.toString());
    }

    private static String lastLogLines(ContainerMember member) {
        List<String> lines;
        try {
            lines = member.logs().lines().toList();
        } catch (RuntimeException e) {
            return "Logs of " + member.hostname() + " aren't available: " + e;
        }
        List<String> tail = lines.subList(Math.max(0, lines.size() - LOG_LINES_IN_FAILURE), lines.size());
        return "Last " + tail.size() + " of " + lines.size() + " log lines of " + member.hostname()
                + ":\n" + String.join("\n", tail);
    }

    // ---------------------------------------------------------------- stopping

    void stop() {
        started = false;
        // Even a thread that's being interrupted has to remove its containers first.
        boolean interrupted = Thread.interrupted();
        try {
            List<ContainerMember> members = new ArrayList<>(servers);
            members.add(keeper);
            Parallel.forEach(members, member -> member.container().stop());
            network.close();
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
