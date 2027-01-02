package io.github.itsakashp.clickhouse.testcluster;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Takes apart the SQL in {@code system.tables}. TTLs and settings can't be read from anywhere else, and
 * neither can constraints on ClickHouse 26.3.
 */
final class Ddl {

    /** {@code lower(s)}, {@code id IN (1)}: the parentheses belong to what's in front of them. */
    private static final Pattern NAME_OR_KEYWORD_BEFORE = Pattern.compile("([\\w`'\"\\])]|\\b(IN|SETTINGS) )$");

    /** {@code 2 * (id + 1)}, {@code NOT (a OR b)}. */
    private static final Pattern OPERATOR_BEFORE =
            Pattern.compile("([-+*/%=<>!|]|\\b(AND|OR|NOT|LIKE|ILIKE)) ?$");

    /** {@code (id + 1) * 2}, {@code (a || b)[1]}. */
    private static final Pattern OPERATOR_AFTER =
            Pattern.compile("^([.\\[]| ([-+*/%=<>!|]|(AND|OR|NOT|IN|GLOBAL|LIKE|ILIKE|IS)\\b))");

    private Ddl() {}

    /** The engine with its arguments, e.g. {@code Distributed('{cluster}', 'default', 'orders')}. */
    static String engine(String engineFull) {
        return split(engineFull, " ").get(0);
    }

    /** The table's TTL, or an empty string. */
    static String ttl(String engineFull) {
        return simplify(after(" TTL ", split(engineFull, " SETTINGS ").get(0)));
    }

    /** The table's settings by name. Those it leaves at the server's default aren't included. */
    static Map<String, String> settings(String engineFull) {
        Map<String, String> settings = new LinkedHashMap<>();
        String list = after(" SETTINGS ", engineFull);
        if (!list.isEmpty()) {
            for (String setting : split(list, ", ")) {
                String[] nameAndValue = setting.split(" = ", 2); // just the name is short for name = true
                settings.put(nameAndValue[0], nameAndValue.length == 1 ? "true" : nameAndValue[1]);
            }
        }
        return settings;
    }

    /**
     * Definitions of a table's indexes, projections or constraints by name.
     *
     * @param keyword {@code INDEX}, {@code PROJECTION} or {@code CONSTRAINT}
     */
    static Map<String, String> elements(String keyword, String createQuery) {
        Map<String, String> elements = new LinkedHashMap<>();
        // CREATE TABLE db.orders (`id` UInt64, CONSTRAINT c CHECK id > 0) ENGINE = ...
        String columnList = split(createQuery, " ").stream()
                .filter(word -> word.startsWith("("))
                .findFirst().orElse("()");
        for (String element : split(columnList.substring(1, columnList.length() - 1), ", ")) {
            List<String> words = split(element, " ");
            if (words.get(0).equals(keyword)) {
                elements.put(words.get(1), simplify(String.join(" ", words.subList(2, words.size()))));
            }
        }
        return elements;
    }

    /**
     * Drops parentheses that don't change anything, like the ones in {@code CHECK (id > 0)}. Since 26.8, a
     * table keeps them from its CREATE but loses them in an ALTER that comes through Keeper, so the same
     * definition can be written differently on two servers.
     */
    static String simplify(String expression) {
        StringBuilder out = new StringBuilder();
        for (int start = 0, end; start < expression.length(); start = end) {
            end = end(expression, start);
            char bracket = expression.charAt(start);
            if (bracket != '(' && bracket != '[') {
                out.append(expression, start, end);
                continue;
            }
            String content = simplify(expression.substring(start + 1, end - 1));
            if (bracket == '(' && !isNeeded(expression.substring(0, start), content, expression.substring(end))) {
                out.append(content);
            } else {
                out.append(bracket).append(content).append(expression.charAt(end - 1));
            }
        }
        return out.toString();
    }

    /** Whether it matters that {@code content} is in parentheses. */
    private static boolean isNeeded(String before, String content, String after) {
        if (NAME_OR_KEYWORD_BEFORE.matcher(before).find()) {
            return true;
        }
        if (split(content, " ").size() == 1) {
            return false; // (id)
        }
        return split(content, ", ").size() > 1 // (id, day)
                || content.startsWith("SELECT ")
                || content.startsWith("WITH ")
                || OPERATOR_BEFORE.matcher(before).find()
                || OPERATOR_AFTER.matcher(after).find();
    }

    /** What follows the first {@code keyword}, or an empty string if there's none. */
    private static String after(String keyword, String sql) {
        List<String> parts = split(sql, keyword);
        return String.join(keyword, parts.subList(1, parts.size()));
    }

    /** Splits at every {@code separator} that isn't inside brackets, a string or a quoted name. */
    private static List<String> split(String sql, String separator) {
        List<String> parts = new ArrayList<>();
        int partStart = 0;
        int i = 0;
        while (i < sql.length()) {
            if (sql.startsWith(separator, i)) {
                parts.add(sql.substring(partStart, i));
                i += separator.length();
                partStart = i;
            } else {
                i = end(sql, i);
            }
        }
        parts.add(sql.substring(partStart));
        return parts;
    }

    /** Where the brackets, string or quoted name that starts at {@code start} ends, or the next character. */
    private static int end(String sql, int start) {
        char first = sql.charAt(start);
        int i = start + 1;
        if (first == '(' || first == '[' || first == '{') {
            while (i < sql.length() && ")]}".indexOf(sql.charAt(i)) < 0) {
                i = end(sql, i);
            }
        } else if (first == '\'' || first == '`' || first == '"') {
            while (i < sql.length() && sql.charAt(i) != first) {
                i += sql.charAt(i) == '\\' ? 2 : 1;
            }
        } else {
            return i;
        }
        return Math.min(i + 1, sql.length());
    }
}
