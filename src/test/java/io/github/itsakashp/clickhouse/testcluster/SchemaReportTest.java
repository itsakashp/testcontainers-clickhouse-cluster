package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.itsakashp.clickhouse.testcluster.SchemaReport.Difference;
import io.github.itsakashp.clickhouse.testcluster.SchemaReport.Kind;
import java.util.List;
import org.junit.jupiter.api.Test;

class SchemaReportTest {

    private final SchemaReport drift = new SchemaReport("test_cluster", List.of(
            new Difference(Kind.MISSING_TABLE, "default", "orders_local",
                    List.of("ch-s2-r2"), "missing"),
            new Difference(Kind.COLUMN_MISMATCH, "default", "audit",
                    List.of("ch-s1-r1", "ch-s1-r2"), "column note is missing")));

    @Test
    void isConsistentWithoutDifferences() {
        SchemaReport clean = new SchemaReport("test_cluster", List.of());

        assertTrue(clean.isConsistent());
        assertEquals("No schema drift in cluster test_cluster", clean.toString());
    }

    @Test
    void ordersDifferencesByDatabaseThenTable() {
        assertFalse(drift.isConsistent());
        assertEquals("audit", drift.differences().get(0).table());
    }

    @Test
    void printsOneLinePerDifference() {
        assertEquals("""
                Schema drift in cluster test_cluster: 2 differences
                  COLUMN_MISMATCH default.audit on ch-s1-r1, ch-s1-r2: column note is missing
                  MISSING_TABLE   default.orders_local on ch-s2-r2: missing""", drift.toString());
    }

    @Test
    void linesUpTablesAfterAKindWithALongName() {
        assertEquals("""
                Schema drift in cluster test_cluster: 2 differences
                  CONSTRAINT_MISMATCH default.audit on ch-s1-r1: constraint c is missing
                  TTL_MISMATCH        default.orders on ch-s1-r1: TTL is none, not day""",
                new SchemaReport("test_cluster", List.of(
                        new Difference(Kind.TTL_MISMATCH, "default", "orders",
                                List.of("ch-s1-r1"), "TTL is none, not day"),
                        new Difference(Kind.CONSTRAINT_MISMATCH, "default", "audit",
                                List.of("ch-s1-r1"), "constraint c is missing"))).toString());
    }

    @Test
    void cannotBeModified() {
        assertThrows(UnsupportedOperationException.class, () -> drift.differences().clear());
    }

    @Test
    void differenceRejectsNulls() {
        assertThrows(NullPointerException.class,
                () -> new Difference(null, "db", "t", List.of(), "x"));
    }
}
