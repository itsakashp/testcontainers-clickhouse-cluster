package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.github.itsakashp.clickhouse.testcluster.SchemaComparison.Column;
import io.github.itsakashp.clickhouse.testcluster.SchemaComparison.Table;
import io.github.itsakashp.clickhouse.testcluster.SchemaComparison.TableName;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SchemaComparisonTest {

    private static final Table ORDERS = table("ReplicatedMergeTree", "id", "id UInt64", "amount Int32");

    @Test
    void findsNothingWhenEveryServerAgrees() {
        assertEquals(List.of(), compare(ORDERS, ORDERS, ORDERS));
    }

    @Test
    void reportsAMissingTable() {
        assertEquals(List.of("MISSING_TABLE [host3] missing, but exists on host1, host2"),
                compare(ORDERS, ORDERS, null));
    }

    @Test
    void reportsADifferentEngine() {
        assertEquals(List.of("ENGINE_MISMATCH [host2] engine is MergeTree, not ReplicatedMergeTree"),
                compare(ORDERS, table("MergeTree", "id", "id UInt64", "amount Int32"), ORDERS));
    }

    @Test
    void reportsADifferentKey() {
        assertEquals(List.of("KEY_MISMATCH [host3] sorting key is (id, amount), not (id)"), compare(
                ORDERS, ORDERS, table("ReplicatedMergeTree", "id, amount", "id UInt64", "amount Int32")));
    }

    @Test
    void reportsMissingAndExtraColumns() {
        assertEquals(List.of("COLUMN_MISMATCH [host2] column amount is missing"),
                compare(ORDERS, table("ReplicatedMergeTree", "id", "id UInt64"), ORDERS));
        assertEquals(List.of("COLUMN_MISMATCH [host2] column note exists only here"), compare(ORDERS,
                table("ReplicatedMergeTree", "id", "id UInt64", "amount Int32", "note String"), ORDERS));
    }

    @Test
    void reportsAChangedColumn() {
        assertEquals(List.of("COLUMN_MISMATCH [host1] column amount is Int64, not Int32"), compare(
                table("ReplicatedMergeTree", "id", "id UInt64", "amount Int64"), ORDERS, ORDERS));
        assertEquals(List.of("COLUMN_MISMATCH [host3] column amount has DEFAULT 7, not no default"), compare(
                ORDERS, ORDERS, table("ReplicatedMergeTree", "id", "id UInt64", "amount Int32 DEFAULT 7")));
    }

    @Test
    void reportsColumnsInAnotherOrderButNotAsWellAsAMissingOne() {
        assertEquals(List.of("COLUMN_MISMATCH [host2] columns are in the order amount, id, not id, amount"),
                compare(ORDERS, table("ReplicatedMergeTree", "id", "amount Int32", "id UInt64"), ORDERS));
    }

    @Test
    void takesTheFirstServersSideInATie() {
        assertEquals(List.of("COLUMN_MISMATCH [host2] column amount is Int64, not Int32"),
                compare(ORDERS, table("ReplicatedMergeTree", "id", "id UInt64", "amount Int64")));
    }

    /** Compares the same table as host1, host2... have it. A null means that server doesn't have it. */
    private static List<String> compare(Table... tables) {
        var servers = new LinkedHashMap<String, Map<TableName, Table>>();
        for (int i = 0; i < tables.length; i++) {
            servers.put("host" + (i + 1),
                    tables[i] == null ? Map.of() : Map.of(new TableName("db", "orders"), tables[i]));
        }
        return SchemaComparison.compare(servers).stream()
                .map(d -> d.kind() + " " + d.hosts() + " " + d.detail())
                .toList();
    }

    /** Columns are written as {@code name type [default]}. */
    private static Table table(String engine, String sortingKey, String... columns) {
        var byName = new LinkedHashMap<String, Column>();
        Arrays.stream(columns).map(column -> column.split(" ", 3)).forEach(parts ->
                byName.put(parts[0], new Column(parts[1], parts.length > 2 ? parts[2] : "")));
        return new Table(engine, Map.of("sorting key", sortingKey), byName);
    }
}
