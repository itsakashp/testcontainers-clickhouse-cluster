package io.github.itsakashp.clickhouse.testcluster;

import java.time.Duration;

/** The point in time that every step of one operation shares. */
final class Deadline {

    private static final Duration POLL_INTERVAL = Duration.ofMillis(100);
    private static final Duration SHORTEST_STEP = Duration.ofSeconds(1);

    private final Duration timeout;
    private final long start = System.nanoTime();

    private Deadline(Duration timeout) {
        this.timeout = timeout;
    }

    static Deadline after(Duration timeout) {
        return new Deadline(timeout);
    }

    /** Time left, or zero once the deadline has passed. */
    Duration remaining() {
        Duration left = timeout.minusNanos(System.nanoTime() - start);
        return left.isNegative() ? Duration.ZERO : left;
    }

    /**
     * Timeout for a query that's part of the operation: the time left, but no more than
     * {@code atMost}, and always enough for a healthy server to answer.
     */
    Duration forQuery(Duration atMost) {
        Duration left = remaining();
        Duration step = left.compareTo(atMost) < 0 ? left : atMost;
        return step.compareTo(SHORTEST_STEP) < 0 ? SHORTEST_STEP : step;
    }

    boolean hasPassed() {
        return remaining().isZero();
    }

    Duration elapsed() {
        return Duration.ofNanos(System.nanoTime() - start);
    }

    /**
     * Waits a moment before the next poll, but never past the deadline.
     *
     * @throws IllegalStateException if the thread is interrupted. It stays interrupted.
     */
    void awaitNextPoll() {
        Duration left = remaining();
        try {
            Thread.sleep((left.compareTo(POLL_INTERVAL) < 0 ? left : POLL_INTERVAL).toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for the cluster", e);
        }
    }

    /** {@code 30 s} or {@code 0.5 s}, for messages. */
    static String format(Duration duration) {
        long millis = duration.toMillis();
        return millis % 1000 == 0 ? millis / 1000 + " s" : "%.1f s".formatted(millis / 1000.0);
    }
}
