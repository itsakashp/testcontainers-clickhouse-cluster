package io.github.itsakashp.clickhouse.testcluster;

import org.testcontainers.containers.GenericContainer;

/**
 * A container in the cluster: a ClickHouse server ({@link ClusterNode}) or the Keeper
 * ({@link ClickHouseTestCluster#keeper()}).
 */
public interface ClusterMember {

    /**
     * Hostname on the cluster's Docker network.
     *
     * @return e.g. {@code ch-s2-r1} for a server, {@code keeper} for the Keeper
     */
    String hostname();

    /**
     * Freezes every process in the container with Docker's pause. State is kept, connections to
     * the container stop getting answers, and Keeper sessions that depend on it eventually
     * expire. Does nothing if it's already paused.
     *
     * <p>A statement sent to a paused server times out for the caller but isn't lost: the server
     * runs it once it's resumed.
     *
     * @throws IllegalStateException if the cluster isn't running
     */
    void pause();

    /** Resumes a paused container. Does nothing if it isn't paused. */
    void unpause();

    /**
     * Whether the container is paused.
     *
     * @return {@code true} between {@link #pause()} and {@link #unpause()}
     */
    boolean isPaused();

    /**
     * Everything the container has logged so far.
     *
     * @return stdout and stderr
     */
    String logs();

    /**
     * The underlying Testcontainers container, for anything this API doesn't cover.
     *
     * @return the container
     */
    GenericContainer<?> container();
}
