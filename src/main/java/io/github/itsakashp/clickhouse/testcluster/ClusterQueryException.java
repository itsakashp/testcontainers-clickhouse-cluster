package io.github.itsakashp.clickhouse.testcluster;

/**
 * A query sent by this library failed: ClickHouse returned an error, or the server didn't answer
 * within the query timeout, for example because it's paused.
 */
public class ClusterQueryException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /** {@link #errorCode()} when ClickHouse gave none, e.g. after a timeout or connection failure. */
    public static final int NO_ERROR_CODE = -1;

    /**
     * ClickHouse's {@code TIMEOUT_EXCEEDED}, e.g. an {@code ON CLUSTER} statement didn't finish on
     * every server in time.
     */
    public static final int TIMEOUT_EXCEEDED = 159;

    /**
     * ClickHouse's {@code TABLE_IS_READ_ONLY}: a replicated table has lost its Keeper session. An
     * {@code INSERT} only fails with it after {@code insert_keeper_max_retries} retries, which by
     * default take longer than the query timeout.
     */
    public static final int TABLE_IS_READ_ONLY = 242;

    /**
     * ClickHouse's {@code KEEPER_EXCEPTION}: a request to Keeper failed, e.g. because the session
     * timed out while it was waiting for the answer.
     */
    public static final int KEEPER_EXCEPTION = 999;

    private final String hostname;
    private final int errorCode;
    private final String sql;

    ClusterQueryException(
            String hostname, int errorCode, String sql, String message, Throwable cause) {
        super(message, cause);
        this.hostname = hostname;
        this.errorCode = errorCode;
        this.sql = sql;
    }

    /**
     * The server the query was sent to.
     *
     * @return e.g. {@code ch-s1-r1}
     */
    public String hostname() {
        return hostname;
    }

    /**
     * The ClickHouse error code.
     *
     * @return the code, or {@link #NO_ERROR_CODE} if ClickHouse gave none
     */
    public int errorCode() {
        return errorCode;
    }

    /**
     * The SQL that failed.
     *
     * @return the statement or query as sent
     */
    public String sql() {
        return sql;
    }
}
