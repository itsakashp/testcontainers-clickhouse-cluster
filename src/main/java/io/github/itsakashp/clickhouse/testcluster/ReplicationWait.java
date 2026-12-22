package io.github.itsakashp.clickhouse.testcluster;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Waits until every replica of every replicated table has caught up. */
final class ReplicationWait {

    /** UNKNOWN_TABLE, UNKNOWN_DATABASE and TABLE_IS_DROPPED: another test dropped it meanwhile. */
    private static final Set<Integer> TABLE_IS_GONE = Set.of(60, 81, 218);

    private ReplicationWait() {}

    static void await(List<ServerNode> servers, Duration timeout) {
        Deadline deadline = Deadline.after(timeout);
        List<String> behind = Parallel.map(servers, server -> syncReplicas(server, deadline)).stream()
                .flatMap(List::stream)
                .toList();
        if (!behind.isEmpty()) {
            throw new AssertionError("Replication didn't catch up within " + Deadline.format(timeout)
                    + ":\n  " + String.join("\n  ", behind));
        }
    }

    /** Returns one line for each table on this server that hasn't caught up. */
    private static List<String> syncReplicas(ServerNode server, Deadline deadline) {
        List<List<String>> tables;
        try {
            tables = Tsv.rows(server.query(
                    "SELECT database, table FROM system.replicas ORDER BY database, table",
                    atLeastOneSecond(deadline.remaining()), Map.of()));
        } catch (ClusterQueryException e) {
            return List.of(server.hostname() + ": can't list its tables. " + e.getMessage());
        }
        List<String> behind = new ArrayList<>();
        for (List<String> table : tables) {
            String problem = syncReplica(server, table.get(0), table.get(1), deadline);
            if (problem != null) {
                behind.add(server.hostname() + " " + table.get(0) + "." + table.get(1) + ": " + problem);
            }
        }
        return behind;
    }

    /** Retries until the deadline, because a replica that just got Keeper back is briefly read-only. */
    private static String syncReplica(ServerNode server, String database, String table, Deadline deadline) {
        String sql = "SYSTEM SYNC REPLICA " + Tsv.identifier(database) + "." + Tsv.identifier(table);
        while (true) {
            Duration remaining = atLeastOneSecond(deadline.remaining());
            try {
                // The server gives up a little before we do, because its message says more than ours.
                server.query(sql, remaining.plusSeconds(1),
                        Map.of("receive_timeout", String.valueOf(remaining.toSeconds())));
                return null;
            } catch (ClusterQueryException e) {
                if (TABLE_IS_GONE.contains(e.errorCode())) {
                    return null;
                }
                if (deadline.hasPassed()) {
                    return e.getMessage();
                }
            }
            try {
                deadline.awaitNextPoll();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return "interrupted while waiting";
            }
        }
    }

    private static Duration atLeastOneSecond(Duration duration) {
        return duration.compareTo(Duration.ofSeconds(1)) < 0 ? Duration.ofSeconds(1) : duration;
    }
}
