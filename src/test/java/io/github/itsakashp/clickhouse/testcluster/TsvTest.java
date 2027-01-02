package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

class TsvTest {

    @Test
    void splitsRowsAndFields() {
        assertEquals(List.of(List.of("1", "a"), List.of("2", "")), Tsv.rows("1\ta\n2\t"));
        assertEquals(List.of(), Tsv.rows(""));
    }

    @Test
    void unescapesFields() {
        assertEquals(List.of(List.of("tab\there", "line\nbreak", "back\\slash", "it's")),
                Tsv.rows("tab\\there\tline\\nbreak\tback\\\\slash\tit\\'s"));
    }

    @Test
    void quotesNamesAndStrings() {
        assertEquals("'it\\'s a \\\\'", Tsv.literal("it's a \\"));
        assertEquals("'two\\nlines'", Tsv.literal("two\nlines"));
        assertEquals("`odd \\` name`", Tsv.identifier("odd ` name"));
    }
}
