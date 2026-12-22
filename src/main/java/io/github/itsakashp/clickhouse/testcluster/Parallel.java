package io.github.itsakashp.clickhouse.testcluster;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;

/** Does the same thing to several containers at once. */
final class Parallel {

    /** How long interrupted steps get to clean up before the caller carries on. */
    private static final long INTERRUPT_GRACE_SECONDS = 30;

    private Parallel() {}

    static <T> void forEach(List<T> items, Consumer<? super T> step) {
        map(items, item -> {
            step.accept(item);
            return null;
        });
    }

    /**
     * Applies {@code step} to every item at the same time and returns the results in the items'
     * order. If a step fails, its exception is thrown only once every other step has ended, so the
     * caller never cleans up underneath a step that's still running.
     */
    static <T, R> List<R> map(List<T> items, Function<? super T, ? extends R> step) {
        ExecutorService pool = Executors.newFixedThreadPool(items.size(), task -> {
            Thread thread = new Thread(task, "clickhouse-test-cluster");
            thread.setDaemon(true);
            return thread;
        });
        try {
            List<Future<R>> steps = new ArrayList<>();
            for (T item : items) {
                steps.add(pool.submit(() -> step.apply(item)));
            }
            List<R> results = new ArrayList<>();
            Throwable failure = null;
            for (Future<R> running : steps) {
                try {
                    results.add(running.get());
                } catch (ExecutionException e) {
                    if (failure == null) {
                        failure = e.getCause();
                    } else {
                        failure.addSuppressed(e.getCause());
                    }
                }
            }
            if (failure instanceof Error error) {
                throw error;
            }
            if (failure != null) {
                throw (RuntimeException) failure; // steps can't throw checked exceptions
            }
            return results;
        } catch (InterruptedException e) {
            pool.shutdownNow();
            awaitTermination(pool);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while working on the cluster", e);
        } finally {
            pool.shutdownNow();
        }
    }

    private static void awaitTermination(ExecutorService pool) {
        try {
            pool.awaitTermination(INTERRUPT_GRACE_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            // Interrupted twice: stop waiting. The caller restores the interrupt flag.
        }
    }
}
