package io.github.itsakashp.clickhouse.testcluster;

import java.util.List;

/** Reads what ClickHouse returns as TabSeparated, and quotes names and strings for SQL. */
final class Tsv {

    private Tsv() {}

    /** Splits a result into rows and unescaped fields. */
    static List<List<String>> rows(String result) {
        if (result.isEmpty()) {
            return List.of();
        }
        return result.lines()
                .map(line -> List.of(line.split("\t", -1)).stream().map(Tsv::unescape).toList())
                .toList();
    }

    private static String unescape(String field) {
        if (field.indexOf('\\') < 0) {
            return field;
        }
        StringBuilder out = new StringBuilder(field.length());
        for (int i = 0; i < field.length(); i++) {
            char c = field.charAt(i);
            if (c != '\\' || i + 1 == field.length()) {
                out.append(c);
                continue;
            }
            char escaped = field.charAt(++i);
            out.append(switch (escaped) {
                case 'b' -> '\b';
                case 'f' -> '\f';
                case 'r' -> '\r';
                case 'n' -> '\n';
                case 't' -> '\t';
                case '0' -> '\0';
                default -> escaped; // \\ and \'
            });
        }
        return out.toString();
    }

    /** A string literal, always on one line. */
    static String literal(String value) {
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'")
                .replace("\n", "\\n").replace("\r", "\\r") + "'";
    }

    /** A quoted database, table or column name. */
    static String identifier(String name) {
        return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`";
    }
}
