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
import java.util.function.Predicate;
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
    record Column(String type, String defaultExpression, String codec, String comment) {}

    /**
     * What's compared about a table. What a table doesn't have is empty.
     *
     * @param engine the engine's name, and for a Distributed table also its arguments
     * @param keys key expressions by name, e.g. {@code sorting key}
     * @param columns columns by name, in table order
     * @param settings values by name
     * @param indexes definitions by name, like {@code projections} and {@code constraints}
     * @param query the SELECT of a view
     */
    record Table(
            String engine,
            Map<String, String> keys,
            LinkedHashMap<String, Column> columns,
            String ttl,
            Map<String, String> settings,
            Map<String, String> indexes,
            Map<String, String> projections,
            Map<String, String> constraints,
            String query,
            String comment) {}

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
        compareTexts(Kind.ENGINE_MISMATCH, name, byHost, "engine", Table::engine);

        for (String key : names(byHost, Table::keys)) {
            compareValues(Kind.KEY_MISMATCH, name, byHost, table -> table.keys().getOrDefault(key, ""),
                    (actual, expected) -> key + " is (" + actual + "), not (" + expected + ")");
        }

        Set<String> columns = names(byHost, Table::columns);
        for (String column : columns) {
            compareColumn(name, byHost, column);
        }
        compareColumnOrder(name, byHost, columns);

        compareTexts(Kind.TTL_MISMATCH, name, byHost, "TTL", Table::ttl);
        for (String setting : names(byHost, Table::settings)) {
            compareValues(Kind.SETTING_MISMATCH, name, byHost,
                    table -> table.settings().getOrDefault(setting, "unset"),
                    (actual, expected) -> "setting " + setting + " is " + actual + ", not " + expected);
        }
        compareDefinitions(Kind.INDEX_MISMATCH, name, byHost, "index", Table::indexes);
        compareDefinitions(Kind.PROJECTION_MISMATCH, name, byHost, "projection", Table::projections);
        compareDefinitions(Kind.CONSTRAINT_MISMATCH, name, byHost, "constraint", Table::constraints);
        compareTexts(Kind.QUERY_MISMATCH, name, byHost, "query", Table::query);
        compareTexts(Kind.COMMENT_MISMATCH, name, byHost, "comment", table -> quoted(table.comment()));
    }

    private void compareColumn(TableName name, LinkedHashMap<String, Table> byHost, String column) {
        LinkedHashMap<String, Table> having = compareExistence(Kind.COLUMN_MISMATCH, name, byHost,
                "column " + column, table -> table.columns().containsKey(column));
        compareTexts(Kind.COLUMN_MISMATCH, name, having, "column " + column,
                table -> table.columns().get(column).type());
        compareValues(Kind.COLUMN_MISMATCH, name, having,
                table -> table.columns().get(column).defaultExpression(),
                (actual, expected) -> "column " + column + " has " + describeDefault(actual)
                        + ", not " + describeDefault(expected));
        compareTexts(Kind.COLUMN_MISMATCH, name, having, "codec of column " + column,
                table -> table.columns().get(column).codec());
        compareTexts(Kind.COMMENT_MISMATCH, name, having, "comment on column " + column,
                table -> quoted(table.columns().get(column).comment()));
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

    private static String quoted(String comment) {
        return comment.isEmpty() ? "" : Tsv.literal(comment);
    }

    /** Compares something a table can have several of, each with a name. */
    private void compareDefinitions(
            Kind kind,
            TableName name,
            LinkedHashMap<String, Table> byHost,
            String type,
            Function<Table, Map<String, String>> definitions) {
        for (String definition : names(byHost, definitions)) {
            LinkedHashMap<String, Table> having = compareExistence(kind, name, byHost,
                    type + " " + definition, table -> definitions.apply(table).containsKey(definition));
            compareTexts(kind, name, having,
                    type + " " + definition, table -> definitions.apply(table).get(definition));
        }
    }

    /** Every name that occurs on at least one server. */
    private static Set<String> names(
            LinkedHashMap<String, Table> byHost, Function<Table, ? extends Map<String, ?>> byName) {
        Set<String> names = new LinkedHashSet<>();
        byHost.values().forEach(table -> names.addAll(byName.apply(table).keySet()));
        return names;
    }

    /** Returns the servers that have it, because only those can be compared any further. */
    private LinkedHashMap<String, Table> compareExistence(
            Kind kind,
            TableName name,
            LinkedHashMap<String, Table> byHost,
            String what,
            Predicate<Table> exists) {
        compareValues(kind, name, byHost, exists::test,
                (actual, expected) -> what + (actual ? " exists only here" : " is missing"));
        LinkedHashMap<String, Table> having = new LinkedHashMap<>(byHost);
        having.values().removeIf(exists.negate());
        return having;
    }

    /** Reports e.g. {@code TTL is day + toIntervalDay(1), not none}. */
    private void compareTexts(
            Kind kind,
            TableName name,
            LinkedHashMap<String, Table> byHost,
            String what,
            Function<Table, String> text) {
        compareValues(kind, name, byHost, text, (actual, expected) -> what
                + " is " + (actual.isEmpty() ? "none" : actual)
                + ", not " + (expected.isEmpty() ? "none" : expected));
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
