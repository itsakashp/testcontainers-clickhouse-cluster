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

    /** No real table has all of these at once. */
    private static final Table EVERYTHING = new Table(
            "MergeTree",
            Map.of(),
            new LinkedHashMap<>(Map.of("id", new Column("UInt64", "", "CODEC(ZSTD(1))", "it's the key"))),
            "day + toIntervalDay(1)",
            Map.of("merge_with_ttl_timeout", "100"),
            Map.of("i", "id TYPE minmax GRANULARITY 1"),
            Map.of("p", "(SELECT id ORDER BY day)"),
            Map.of("c", "CHECK id > 0"),
            "SELECT id FROM db.orders",
            "two\nlines");

    private static final Table NOTHING = table("MergeTree", "", "id UInt64");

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
    void reportsWhatOnlyOneServerHas() {
        assertEquals(List.of(
                "COLUMN_MISMATCH [host2] codec of column id is CODEC(ZSTD(1)), not none",
                "COMMENT_MISMATCH [host2] comment on column id is 'it\\'s the key', not none",
                "TTL_MISMATCH [host2] TTL is day + toIntervalDay(1), not none",
                "SETTING_MISMATCH [host2] setting merge_with_ttl_timeout is 100, not unset",
                "INDEX_MISMATCH [host2] index i exists only here",
                "PROJECTION_MISMATCH [host2] projection p exists only here",
                "CONSTRAINT_MISMATCH [host2] constraint c exists only here",
                "QUERY_MISMATCH [host2] query is SELECT id FROM db.orders, not none",
                "COMMENT_MISMATCH [host2] comment is 'two\\nlines', not none"),
                compare(NOTHING, EVERYTHING, NOTHING));
    }

    @Test
    void reportsWhatOnlyOneServerLacks() {
        assertEquals(List.of(
                "COLUMN_MISMATCH [host2] codec of column id is none, not CODEC(ZSTD(1))",
                "COMMENT_MISMATCH [host2] comment on column id is none, not 'it\\'s the key'",
                "TTL_MISMATCH [host2] TTL is none, not day + toIntervalDay(1)",
                "SETTING_MISMATCH [host2] setting merge_with_ttl_timeout is unset, not 100",
                "INDEX_MISMATCH [host2] index i is missing",
                "PROJECTION_MISMATCH [host2] projection p is missing",
                "CONSTRAINT_MISMATCH [host2] constraint c is missing",
                "QUERY_MISMATCH [host2] query is none, not SELECT id FROM db.orders",
                "COMMENT_MISMATCH [host2] comment is none, not 'two\\nlines'"),
                compare(EVERYTHING, NOTHING, EVERYTHING));
    }

    @Test
    void reportsAnIndexWithAnotherDefinition() {
        assertEquals(List.of("INDEX_MISMATCH [host3] index i is id TYPE set(10) GRANULARITY 1, "
                        + "not id TYPE minmax GRANULARITY 1"),
                compare(indexed("id TYPE minmax GRANULARITY 1"), indexed("id TYPE minmax GRANULARITY 1"),
                        indexed("id TYPE set(10) GRANULARITY 1")));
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
                byName.put(parts[0], new Column(parts[1], parts.length > 2 ? parts[2] : "", "", "")));
        return new Table(engine, Map.of("sorting key", sortingKey), byName,
                "", Map.of(), Map.of(), Map.of(), Map.of(), "", "");
    }

    private static Table indexed(String definition) {
        return new Table("MergeTree", Map.of(), new LinkedHashMap<>(),
                "", Map.of(), Map.of("i", definition), Map.of(), Map.of(), "", "");
    }
}
