package io.github.itsakashp.clickhouse.testcluster;

import io.github.itsakashp.clickhouse.testcluster.SchemaComparison.Column;
import io.github.itsakashp.clickhouse.testcluster.SchemaComparison.Table;
import io.github.itsakashp.clickhouse.testcluster.SchemaComparison.TableName;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Reads table definitions from one server. An unreachable server is an error, never a missing table. */
final class SchemaReader {

    /**
     * A materialized view without a TO table keeps its rows in a table named after the view's UUID.
     * Other engines with inner tables put what the table is for in front of the UUID.
     */
    private static final Pattern INNER_TABLE = Pattern.compile("\\.inner_id\\.(?:(\\w+)\\.)?([0-9a-f-]{36})");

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

        // A refreshable view fills a new .tmp table on every refresh, whenever its server gets to it.
        List<List<String>> tables = Tsv.rows(server.query("""
                SELECT database, name, uuid, engine, engine_full, create_table_query, as_select, comment,
                    sorting_key, partition_key, primary_key, sampling_key
                FROM system.tables
                WHERE %s AND NOT is_temporary AND NOT startsWith(name, '.tmp.inner_id.')
                """.formatted(filter)));

        Map<TableName, LinkedHashMap<String, Column>> columns = Tsv.rows(server.query("""
                SELECT database, table, name, type, default_kind, default_expression, compression_codec, comment
                FROM system.columns
                WHERE %s
                ORDER BY database, table, position
                """.formatted(filter))).stream()
                .collect(Collectors.groupingBy(
                        row -> new TableName(row.get(0), row.get(1)),
                        Collectors.toMap(
                                row -> row.get(2),
                                row -> new Column(
                                        row.get(3),
                                        (row.get(4) + " " + Ddl.simplify(row.get(5))).strip(),
                                        row.get(6),
                                        row.get(7)),
                                (a, b) -> a,
                                LinkedHashMap::new)));

        Map<String, String> namesByUuid = tables.stream().collect(Collectors.toMap(
                row -> row.get(2), row -> row.get(1), (a, b) -> a)); // not every database has UUIDs
        return tables.stream().collect(Collectors.toMap(
                row -> new TableName(row.get(0), sameNameOnEveryServer(row.get(1), namesByUuid)),
                row -> table(row, columns.getOrDefault(
                        new TableName(row.get(0), row.get(1)), new LinkedHashMap<>()))));
    }

    private static Table table(List<String> row, LinkedHashMap<String, Column> columns) {
        String engine = row.get(3);
        String engineFull = row.get(4);
        String createQuery = row.get(5);
        return new Table(
                // Other engines' arguments can differ on purpose, e.g. a replica's name.
                engine.equals("Distributed") ? Ddl.engine(engineFull) : engine,
                keys(row),
                columns,
                Ddl.ttl(engineFull),
                Ddl.settings(engineFull),
                Ddl.elements("INDEX", createQuery),
                Ddl.elements("PROJECTION", createQuery),
                Ddl.elements("CONSTRAINT", createQuery),
                row.get(6),
                row.get(7));
    }

    /** Names an inner table after its view, because the view's UUID can differ between servers. */
    private static String sameNameOnEveryServer(String table, Map<String, String> namesByUuid) {
        Matcher inner = INNER_TABLE.matcher(table);
        if (!inner.matches() || !namesByUuid.containsKey(inner.group(2))) {
            return table;
        }
        String purpose = inner.group(1) == null ? "" : " " + inner.group(1);
        return namesByUuid.get(inner.group(2)) + " (inner table" + purpose + ")";
    }

    private static Map<String, String> keys(List<String> row) {
        LinkedHashMap<String, String> keys = new LinkedHashMap<>();
        List<String> names = List.of("sorting key", "partition key", "primary key", "sampling key");
        for (int i = 0; i < names.size(); i++) {
            keys.put(names.get(i), Ddl.simplify(row.get(8 + i)));
        }
        return keys;
    }
}
