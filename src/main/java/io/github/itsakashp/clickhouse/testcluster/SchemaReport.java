package io.github.itsakashp.clickhouse.testcluster;

import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * The result of comparing table definitions across every server in a cluster.
 *
 * @see ClickHouseTestCluster#schemaReport(String...)
 */
public final class SchemaReport {

    /** What differs between servers. */
    public enum Kind {
        /** The table exists on some servers and not on others. */
        MISSING_TABLE,
        /**
         * The engine differs, e.g. MergeTree on one server and ReplicatedMergeTree on another. For a
         * Distributed table, its cluster, target table and sharding key count as well.
         */
        ENGINE_MISMATCH,
        /** The sorting, partition, primary or sampling key differs. */
        KEY_MISMATCH,
        /** A column is missing, or its position, type, default or codec differs. */
        COLUMN_MISMATCH,
        /** The table's TTL differs. */
        TTL_MISMATCH,
        /** A table setting differs, or only some servers set it. */
        SETTING_MISMATCH,
        /** A data-skipping index is missing, or its definition differs. */
        INDEX_MISMATCH,
        /** A projection is missing, or its definition differs. */
        PROJECTION_MISMATCH,
        /** A constraint is missing, or its definition differs. */
        CONSTRAINT_MISMATCH,
        /** The query of a view or materialized view differs. */
        QUERY_MISMATCH,
        /** The comment on a table or column differs. */
        COMMENT_MISMATCH
    }

    /**
     * One difference between servers.
     *
     * @param kind what differs
     * @param database the table's database
     * @param table the table. The inner table of a materialized view is named after the view, e.g.
     *     {@code totals (inner table)}, because its real name can differ between servers.
     * @param hosts servers whose definition differs from the most common one. On a tie, which is
     *     every difference between two servers, the first server's definition counts as the most
     *     common. For {@link Kind#MISSING_TABLE}, the servers that don't have the table.
     * @param detail what differs, in words, e.g. {@code column note is missing}
     */
    public record Difference(
            Kind kind, String database, String table, List<String> hosts, String detail) {

        /** Checks for nulls and copies {@code hosts}. */
        public Difference {
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(database, "database");
            Objects.requireNonNull(table, "table");
            hosts = List.copyOf(hosts);
            Objects.requireNonNull(detail, "detail");
        }
    }

    private static final Comparator<Difference> ORDER = Comparator
            .comparing(Difference::database)
            .thenComparing(Difference::table)
            .thenComparing(Difference::kind);

    private final String clusterName;
    private final List<Difference> differences;

    SchemaReport(String clusterName, List<Difference> differences) {
        this.clusterName = Objects.requireNonNull(clusterName, "clusterName");
        this.differences = differences.stream().sorted(ORDER).toList();
    }

    /**
     * Whether every server has the same table definitions.
     *
     * @return {@code true} if no differences were found
     */
    public boolean isConsistent() {
        return differences.isEmpty();
    }

    /**
     * Every difference found, ordered by database, table and kind.
     *
     * @return an unmodifiable list, empty when the schema is consistent
     */
    public List<Difference> differences() {
        return differences;
    }

    /**
     * One line per difference. This is the failure message of
     * {@link ClickHouseTestCluster#assertSchemaConsistent(String...)}.
     */
    @Override
    public String toString() {
        if (differences.isEmpty()) {
            return "No schema drift in cluster " + clusterName;
        }
        StringBuilder out = new StringBuilder()
                .append("Schema drift in cluster ").append(clusterName).append(": ")
                .append(differences.size())
                .append(differences.size() == 1 ? " difference" : " differences");
        // Most kinds fit into 15 characters. A longer one moves the whole column.
        int kindWidth = differences.stream().mapToInt(d -> d.kind().name().length()).reduce(15, Math::max);
        for (Difference d : differences) {
            out.append('\n').append(String.format("  %-" + kindWidth + "s %s.%s on %s: %s",
                    d.kind(), d.database(), d.table(), String.join(", ", d.hosts()), d.detail()));
        }
        return out.toString();
    }
}
