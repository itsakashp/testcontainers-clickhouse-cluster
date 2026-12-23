package io.github.itsakashp.clickhouse.testcluster;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Waits until every {@code ON CLUSTER} task has finished on every server. */
final class DdlQueueWait {

    /** A healthy server reads the queue in milliseconds. One without Keeper takes a minute to fail. */
    private static final Duration READ_TIMEOUT = Duration.ofSeconds(5);

    /**
     * One row for each unfinished task: its name, the servers that haven't finished it and its SQL.
     * A task that failed is Finished too. Removing is a finished one that's being cleaned up.
     */
    private static final String UNFINISHED_TASKS = """
            SELECT entry, arrayStringConcat(arraySort(groupArray(ifNull(host, 'unknown'))), ', '), any(query)
            FROM system.distributed_ddl_queue
            WHERE ifNull(status NOT IN ('Finished', 'Removing'), true)
            GROUP BY entry
            ORDER BY entry
            """;

    private DdlQueueWait() {}

    /** Returns one line for each task that's still unfinished after {@code timeout}. */
    static List<String> await(List<ServerNode> servers, Duration timeout) {
        Deadline deadline = Deadline.after(timeout);
        while (true) {
            List<String> unfinished = unfinishedTasks(servers, deadline);
            if (unfinished.isEmpty() || deadline.hasPassed()) {
                return unfinished;
            }
            deadline.awaitNextPoll();
        }
    }

    /** The queue is in Keeper, so whichever server answers first knows about all of them. */
    private static List<String> unfinishedTasks(List<ServerNode> servers, Deadline deadline) {
        List<String> failures = new ArrayList<>();
        for (ServerNode server : servers) {
            if (server.isPaused()) {
                continue; // it would only use up the time
            }
            try {
                return Tsv.rows(server.query(UNFINISHED_TASKS, deadline.forQuery(READ_TIMEOUT), Map.of())).stream()
                        .map(task -> task.get(0) + " on " + task.get(1) + ": " + task.get(2))
                        .toList();
            } catch (ClusterQueryException e) {
                failures.add("can't read the queue. " + e.getMessage());
            }
            if (deadline.hasPassed()) {
                break;
            }
        }
        return failures.isEmpty() ? List.of("can't read the queue, because every server is paused") : failures;
    }
}
