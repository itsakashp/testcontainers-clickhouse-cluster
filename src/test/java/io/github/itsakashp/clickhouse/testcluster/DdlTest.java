package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The SQL is what ClickHouse 26.3 to 26.12 has in {@code system.tables}. */
class DdlTest {

    private static final String ENGINE_FULL = "MergeTree PARTITION BY toYYYYMM(day) PRIMARY KEY day ORDER BY (day, id)"
            + " TTL day + toIntervalDay(1) WHERE id = 3, day + toIntervalDay(2) RECOMPRESS CODEC(ZSTD(9))"
            + " SETTINGS index_granularity = 1024, merge_with_ttl_timeout = 100";

    /** Names and texts that look like the syntax around them. */
    private static final String CREATE_QUERY = "CREATE TABLE db.`t (1)` (`day` Date,"
            + " `id` UInt64 COMMENT 'it\\'s the \\\\ id, CONSTRAINT x' CODEC(Delta(8), ZSTD(3)),"
            + " `INDEX` String DEFAULT 'a, CONSTRAINT b CHECK (1',"
            + " INDEX i id TYPE minmax GRANULARITY 1,"
            + " INDEX `odd idx` lower(`odd \\`name, CONSTRAINT`) TYPE ngrambf_v1(3, 256, 2, 0) GRANULARITY 4,"
            + " CONSTRAINT c CHECK id > 0,"
            + " CONSTRAINT `odd, c` ASSUME (id < 100) AND (day != toDate('2020-01-01')),"
            + " PROJECTION p (SELECT id ORDER BY day),"
            + " PROJECTION totals (SELECT day, sum(id) GROUP BY day))"
            + " ENGINE = " + ENGINE_FULL + " COMMENT 'table, TTL x SETTINGS y'";

    @Test
    void readsTheTtl() {
        assertEquals("day + toIntervalDay(1) WHERE id = 3, day + toIntervalDay(2) RECOMPRESS CODEC(ZSTD(9))",
                Ddl.ttl(ENGINE_FULL));
        assertEquals("", Ddl.ttl("MergeTree ORDER BY id SETTINGS index_granularity = 8192"));
        assertEquals("", Ddl.ttl(""));
    }

    @Test
    void readsSettings() {
        assertEquals(Map.of("index_granularity", "1024", "merge_with_ttl_timeout", "100"), Ddl.settings(ENGINE_FULL));
        assertEquals(Map.of("disk", "disk(type = 'local', path = '[HIDDEN]')", "min_bytes_for_wide_part", "0"),
                Ddl.settings("MergeTree ORDER BY id SETTINGS disk = disk(type = 'local', path = '[HIDDEN]'),"
                        + " min_bytes_for_wide_part = 0"));
        assertEquals(Map.of(), Ddl.settings("Log"));
    }

    /** Since 26.8 it's kept the way it was written. */
    @Test
    void readsASettingThatIsSwitchedOnWithoutAValue() {
        assertEquals(Map.of("allow_nullable_key", "true", "index_granularity", "8192"),
                Ddl.settings("MergeTree ORDER BY id SETTINGS allow_nullable_key, index_granularity = 8192"));
    }

    @Test
    void readsTheEngineWithItsArguments() {
        assertEquals("Distributed('{cluster}', 'db', 'orders', cityHash64(id, day))", Ddl.engine(
                "Distributed('{cluster}', 'db', 'orders', cityHash64(id, day)) SETTINGS fsync_after_insert = 1"));
    }

    @Test
    void readsIndexesProjectionsAndConstraints() {
        assertEquals(Map.of(
                "i", "id TYPE minmax GRANULARITY 1",
                "`odd idx`", "lower(`odd \\`name, CONSTRAINT`) TYPE ngrambf_v1(3, 256, 2, 0) GRANULARITY 4"),
                Ddl.elements("INDEX", CREATE_QUERY));
        assertEquals(Map.of(
                "p", "(SELECT id ORDER BY day)",
                "totals", "(SELECT day, sum(id) GROUP BY day)"),
                Ddl.elements("PROJECTION", CREATE_QUERY));
        assertEquals(Map.of(
                "c", "CHECK id > 0",
                "`odd, c`", "ASSUME (id < 100) AND (day != toDate('2020-01-01'))"),
                Ddl.elements("CONSTRAINT", CREATE_QUERY));
    }

    @Test
    void findsNoneWithoutAColumnList() {
        for (String query : List.of("", "CREATE TABLE db.a ENGINE = Alias('db', 'orders')")) {
            assertEquals(Map.of(), Ddl.elements("INDEX", query));
        }
    }

    /** A CREATE keeps the text on the left. An ALTER through Keeper turns it into the one on the right. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
        "CHECK (id > 0)                            | CHECK id > 0",
        "CHECK ((id) > 0) AND ((s) != '')          | CHECK (id > 0) AND (s != '')",
        "CHECK ((id > 0) AND (day > '2020-01-01')) | CHECK (id > 0) AND (day > '2020-01-01')",
        "CHECK if((id > 0), (id), (1 + 1)) = 1     | CHECK if(id > 0, id, 1 + 1) = 1",
        "CHECK [(id), 2] = arr                     | CHECK [id, 2] = arr",
        "(id) TYPE minmax GRANULARITY 1            | id TYPE minmax GRANULARITY 1",
        "(id + 1) TYPE minmax GRANULARITY 1        | id + 1 TYPE minmax GRANULARITY 1",
        "(id, (day)) TYPE minmax GRANULARITY 1     | (id, day) TYPE minmax GRANULARITY 1",
        "(SELECT (id), day ORDER BY (day))         | (SELECT id, day ORDER BY day)",
        "(day + toIntervalDay(1)) WHERE (id = 3)   | day + toIntervalDay(1) WHERE id = 3",
    })
    void dropsParenthesesThatChangeNothing(String created, String altered) {
        assertEquals(altered, Ddl.simplify(created));
        assertEquals(altered, Ddl.simplify(altered));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "((id + 1) * 2) > 0",
        "(id + (1 * 2)) > 0",
        "(id > 0) AND ((id < 9) OR (id = 20))",
        "NOT (id > 0)",
        "-(id + 1)",
        "(a || b)[1]",
        "(id + 1) IS NULL",
        "id IN (1)",
        "(id, day) IN ((1, '2020-01-01'))",
        "arrayExists((x, y) -> (x > y), a, b)",
        "quantile(0.5)(id)",
        "'(a)' = `odd (name)`",
        "(SELECT id ORDER BY day) WITH SETTINGS (index_granularity = 128)",
    })
    void keepsParenthesesThatMatter(String sql) {
        assertEquals(sql, Ddl.simplify(sql));
    }
}
