package io.github.itsakashp.clickhouse.testcluster;

import io.github.itsakashp.clickhouse.testcluster.SchemaComparison.TableName;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Waits until every replica of every replicated table has caught up. */
final class ReplicationWait {

    /** UNKNOWN_TABLE, UNKNOWN_DATABASE and TABLE_IS_DROPPED: another test dropped it meanwhile. */
    private static final Set<Integer> TABLE_IS_GONE = Set.of(60, 81, 218);

    private ReplicationWait() {}

    /** Returns one line for each table on each server that's still behind after {@code timeout}. */
    static List<String> await(List<ServerNode> servers, Duration timeout) {
        Deadline deadline = Deadline.after(timeout);
        return Parallel.map(servers, server -> syncReplicas(server, deadline)).stream()
                .flatMap(List::stream)
                .toList();
    }

    private static List<String> syncReplicas(ServerNode server, Deadline deadline) {
        Map<TableName, String> behind = new LinkedHashMap<>();
        try {
            Tsv.rows(server.query("SELECT database, table FROM system.replicas ORDER BY database, table",
                            deadline.forQuery(deadline.remaining()), Map.of()))
                    .forEach(row -> behind.put(new TableName(row.get(0), row.get(1)), "not checked in time"));
        } catch (ClusterQueryException e) {
            return List.of(server.hostname() + ": can't list its tables. " + e.getMessage());
        }

        // Each round is more patient than the last, so a stuck table doesn't use up the others' time.
        // Errors are retried too: a replica that just got Keeper back is read-only for a moment.
        Duration patience = Duration.ofSeconds(1);
        while (true) {
            for (TableName table : List.copyOf(behind.keySet())) {
                if (deadline.hasPassed()) {
                    break;
                }
                String problem = syncReplica(server, table, deadline.forQuery(patience));
                if (problem == null) {
                    behind.remove(table);
                } else {
                    behind.put(table, problem);
                }
            }
            if (behind.isEmpty() || deadline.hasPassed()) {
                break;
            }
            deadline.awaitNextPoll();
            patience = patience.multipliedBy(2);
        }
        return behind.entrySet().stream()
                .map(entry -> server.hostname() + " " + entry.getKey().database() + "."
                        + entry.getKey().table() + ": " + entry.getValue())
                .toList();
    }

    /** Returns null once the table has caught up, otherwise what's wrong. */
    private static String syncReplica(ServerNode server, TableName table, Duration timeout) {
        try {
            // The server gives up a little before we do, because its answer says more than ours.
            server.query(
                    "SYSTEM SYNC REPLICA " + Tsv.identifier(table.database()) + "." + Tsv.identifier(table.table()),
                    timeout.plusSeconds(1),
                    Map.of("receive_timeout", String.valueOf(timeout.toMillis() / 1000.0)));
            return null;
        } catch (ClusterQueryException e) {
            if (TABLE_IS_GONE.contains(e.errorCode())) {
                return null;
            }
            return e.errorCode() == ClusterQueryException.TIMEOUT_EXCEEDED
                    ? firstInQueue(server, table, timeout, e)
                    : e.getMessage();
        }
    }

    /** What a replica that timed out is still waiting for. The error itself doesn't say. */
    private static String firstInQueue(
            ServerNode server, TableName table, Duration timeout, ClusterQueryException timedOut) {
        try {
            return Tsv.rows(server.query("""
                    SELECT count() OVER (), trim(type || ' ' || new_part_name),
                        if(last_exception = '', postpone_reason, last_exception)
                    FROM system.replication_queue
                    WHERE database = %s AND table = %s
                    ORDER BY position LIMIT 1
                    """.formatted(Tsv.literal(table.database()), Tsv.literal(table.table())), timeout, Map.of()))
                    .stream().findFirst()
                    .map(entry -> (entry.get(0) + " left in its replication queue, next is "
                            + entry.get(1) + ". " + entry.get(2)).strip())
                    .orElse(timedOut.getMessage());
        } catch (ClusterQueryException e) {
            return e.getMessage();
        }
    }
}
