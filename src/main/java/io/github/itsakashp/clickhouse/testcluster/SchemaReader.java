package io.github.itsakashp.clickhouse.testcluster;

import io.github.itsakashp.clickhouse.testcluster.SchemaComparison.Column;
import io.github.itsakashp.clickhouse.testcluster.SchemaComparison.Table;
import io.github.itsakashp.clickhouse.testcluster.SchemaComparison.TableName;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Reads table definitions from one server. An unreachable server is an error, never a missing table. */
final class SchemaReader {

    private SchemaReader() {}

    /** Names of every database on a server. */
    static Set<String> databases(ServerNode server) {
        return Tsv.rows(server.query("SELECT name FROM system.databases")).stream()
                .map(row -> row.get(0))
                .collect(Collectors.toSet());
    }

    /** Reads the given databases, or every non-system one if none are given. */
    static Map<TableName, Table> read(ServerNode server, List<String> databases) {
        String filter = databases.isEmpty()
                ? "database NOT IN ('system', 'information_schema', 'INFORMATION_SCHEMA')"
                : "database IN (" + databases.stream().map(Tsv::literal).collect(Collectors.joining(", ")) + ")";

        Map<TableName, LinkedHashMap<String, Column>> columns = Tsv.rows(server.query("""
                SELECT database, table, name, type, default_kind, default_expression
                FROM system.columns
                WHERE %s
                ORDER BY database, table, position
                """.formatted(filter))).stream()
                .collect(Collectors.groupingBy(
                        row -> new TableName(row.get(0), row.get(1)),
                        Collectors.toMap(
                                row -> row.get(2),
                                row -> new Column(row.get(3), (row.get(4) + " " + row.get(5)).strip()),
                                (a, b) -> a,
                                LinkedHashMap::new)));

        List<List<String>> tables = Tsv.rows(server.query("""
                SELECT database, name, engine, sorting_key, partition_key, primary_key, sampling_key
                FROM system.tables
                WHERE %s AND NOT is_temporary
                """.formatted(filter)));

        return tables.stream().collect(Collectors.toMap(
                row -> new TableName(row.get(0), row.get(1)),
                row -> new Table(row.get(2), keys(row), columns.getOrDefault(
                        new TableName(row.get(0), row.get(1)), new LinkedHashMap<>()))));
    }

    private static Map<String, String> keys(List<String> row) {
        LinkedHashMap<String, String> keys = new LinkedHashMap<>();
        List<String> names = List.of("sorting key", "partition key", "primary key", "sampling key");
        for (int i = 0; i < names.size(); i++) {
            keys.put(names.get(i), row.get(3 + i));
        }
        return keys;
    }
}
