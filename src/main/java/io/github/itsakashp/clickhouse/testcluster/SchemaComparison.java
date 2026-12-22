package io.github.itsakashp.clickhouse.testcluster;

import io.github.itsakashp.clickhouse.testcluster.SchemaReport.Difference;
import io.github.itsakashp.clickhouse.testcluster.SchemaReport.Kind;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Finds the differences between the table definitions of several servers. */
final class SchemaComparison {

    /** A table's full name. */
    record TableName(String database, String table) implements Comparable<TableName> {
        @Override
        public int compareTo(TableName other) {
            int byDatabase = database.compareTo(other.database);
            return byDatabase != 0 ? byDatabase : table.compareTo(other.table);
        }
    }

    /** What's compared about a column besides its name and position. */
    record Column(String type, String defaultExpression) {}

    /**
     * What's compared about a table.
     *
     * @param keys key expressions by name, e.g. {@code sorting key}
     * @param columns columns by name, in table order
     */
    record Table(String engine, Map<String, String> keys, LinkedHashMap<String, Column> columns) {}

    private final List<Difference> differences = new ArrayList<>();

    private SchemaComparison() {}

    /**
     * Compares servers with each other.
     *
     * @param servers every server's tables by hostname, in topology order. On a tie, the first
     *     server's definition counts as the expected one.
     */
    static List<Difference> compare(LinkedHashMap<String, Map<TableName, Table>> servers) {
        SchemaComparison comparison = new SchemaComparison();
        Set<TableName> names = new TreeSet<>();
        servers.values().forEach(tables -> names.addAll(tables.keySet()));
        for (TableName name : names) {
            LinkedHashMap<String, Table> byHost = new LinkedHashMap<>();
            List<String> missing = new ArrayList<>();
            servers.forEach((host, tables) -> {
                if (tables.containsKey(name)) {
                    byHost.put(host, tables.get(name));
                } else {
                    missing.add(host);
                }
            });
            if (!missing.isEmpty()) {
                comparison.add(Kind.MISSING_TABLE, name, missing,
                        "missing, but exists on " + String.join(", ", byHost.keySet()));
            }
            comparison.compareTable(name, byHost);
        }
        return comparison.differences;
    }

    private void compareTable(TableName name, LinkedHashMap<String, Table> byHost) {
        compareValues(Kind.ENGINE_MISMATCH, name, byHost, Table::engine,
                (actual, expected) -> "engine is " + actual + ", not " + expected);

        Set<String> keys = new LinkedHashSet<>();
        byHost.values().forEach(table -> keys.addAll(table.keys().keySet()));
        for (String key : keys) {
            compareValues(Kind.KEY_MISMATCH, name, byHost, table -> table.keys().getOrDefault(key, ""),
                    (actual, expected) -> key + " is (" + actual + "), not (" + expected + ")");
        }

        Set<String> columns = new LinkedHashSet<>();
        byHost.values().forEach(table -> columns.addAll(table.columns().keySet()));
        for (String column : columns) {
            compareColumn(name, byHost, column);
        }
        compareColumnOrder(name, byHost, columns);
    }

    private void compareColumn(TableName name, LinkedHashMap<String, Table> byHost, String column) {
        compareValues(Kind.COLUMN_MISMATCH, name, byHost, table -> table.columns().containsKey(column),
                (exists, expected) -> "column " + column + (exists ? " exists only here" : " is missing"));

        LinkedHashMap<String, Table> having = new LinkedHashMap<>(byHost);
        having.values().removeIf(table -> !table.columns().containsKey(column));
        compareValues(Kind.COLUMN_MISMATCH, name, having, table -> table.columns().get(column).type(),
                (actual, expected) -> "column " + column + " is " + actual + ", not " + expected);
        compareValues(Kind.COLUMN_MISMATCH, name, having,
                table -> table.columns().get(column).defaultExpression(),
                (actual, expected) -> "column " + column + " has " + describeDefault(actual)
                        + ", not " + describeDefault(expected));
    }

    /** Only looks at columns every server has, so a missing column isn't also reported as a move. */
    private void compareColumnOrder(
            TableName name, LinkedHashMap<String, Table> byHost, Set<String> columns) {
        List<String> shared = columns.stream()
                .filter(column -> byHost.values().stream()
                        .allMatch(table -> table.columns().containsKey(column)))
                .toList();
        compareValues(Kind.COLUMN_MISMATCH, name, byHost,
                table -> table.columns().keySet().stream()
                        .filter(shared::contains)
                        .collect(Collectors.joining(", ")),
                (actual, expected) -> "columns are in the order " + actual + ", not " + expected);
    }

    private static String describeDefault(String defaultExpression) {
        return defaultExpression.isEmpty() ? "no default" : defaultExpression;
    }

    /** Reports each value that isn't the most common one, with the servers that have it. */
    private <V> void compareValues(
            Kind kind,
            TableName name,
            LinkedHashMap<String, Table> byHost,
            Function<Table, V> value,
            BiFunction<V, V, String> detail) {
        LinkedHashMap<V, List<String>> hostsByValue = new LinkedHashMap<>();
        byHost.forEach((host, table) ->
                hostsByValue.computeIfAbsent(value.apply(table), v -> new ArrayList<>()).add(host));
        if (hostsByValue.size() < 2) {
            return;
        }
        V expected = null;
        int most = 0;
        for (Map.Entry<V, List<String>> entry : hostsByValue.entrySet()) {
            if (entry.getValue().size() > most) { // on a tie, the first server's value stays
                expected = entry.getKey();
                most = entry.getValue().size();
            }
        }
        for (Map.Entry<V, List<String>> entry : hostsByValue.entrySet()) {
            if (!entry.getKey().equals(expected)) {
                add(kind, name, entry.getValue(), detail.apply(entry.getKey(), expected));
            }
        }
    }

    private void add(Kind kind, TableName name, List<String> hosts, String detail) {
        differences.add(new Difference(kind, name.database(), name.table(), hosts, detail));
    }
}
