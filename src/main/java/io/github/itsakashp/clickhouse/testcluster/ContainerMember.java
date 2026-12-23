package io.github.itsakashp.clickhouse.testcluster;

import com.github.dockerjava.api.DockerClient;
import java.util.function.Consumer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.startupcheck.StartupCheckStrategy;
import org.testcontainers.containers.wait.strategy.AbstractWaitStrategy;
import org.testcontainers.utility.DockerImageName;

/** A container in the cluster. Used as is for the Keeper; {@link ServerNode} adds what a server has. */
class ContainerMember implements ClusterMember {

    private final String hostname;
    private final GenericContainer<?> container;

    ContainerMember(
            String hostname, String image, Network network, Consumer<GenericContainer<?>> setup) {
        this.hostname = hostname;
        this.container = new GenericContainer<>(DockerImageName.parse(image))
                .withNetwork(network)
                .withNetworkAliases(hostname)
                .withCreateContainerCmdModifier(command -> command.withHostName(hostname))
                // Testcontainers removes a container that fails its own checks, along with the logs
                // that say why. ClusterRuntime checks for readiness instead.
                .withStartupCheckStrategy(new NoStartupCheck())
                .waitingFor(new NoWait());
        setup.accept(container);
    }

    @Override
    public final String hostname() {
        return hostname;
    }

    @Override
    public final void pause() {
        requireStarted();
        if (!isPaused()) {
            container.getDockerClient().pauseContainerCmd(container.getContainerId()).exec();
        }
    }

    @Override
    public final void unpause() {
        if (isPaused()) {
            container.getDockerClient().unpauseContainerCmd(container.getContainerId()).exec();
        }
    }

    @Override
    public final boolean isPaused() {
        return container.getContainerId() != null
                && Boolean.TRUE.equals(container.getCurrentContainerInfo().getState().getPaused());
    }

    @Override
    public final String logs() {
        requireStarted();
        return container.getLogs();
    }

    @Override
    public final GenericContainer<?> container() {
        return container;
    }

    final void requireStarted() {
        if (container.getContainerId() == null) {
            throw new IllegalStateException(hostname + " isn't running. Start the cluster first.");
        }
    }

    @Override
    public final String toString() {
        return hostname;
    }

    private static final class NoStartupCheck extends StartupCheckStrategy {
        @Override
        public StartupStatus checkStartupState(DockerClient dockerClient, String containerId) {
            return StartupStatus.SUCCESSFUL;
        }
    }

    private static final class NoWait extends AbstractWaitStrategy {
        @Override
        protected void waitUntilReady() {}
    }
}
