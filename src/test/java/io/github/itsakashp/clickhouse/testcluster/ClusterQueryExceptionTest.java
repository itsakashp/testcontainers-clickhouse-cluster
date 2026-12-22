package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class ClusterQueryExceptionTest {

    @Test
    void carriesTheServerCodeAndMessage() {
        ClusterQueryException e = new ClusterQueryException("ch-s1-r1",
                ClusterQueryException.TIMEOUT_EXCEEDED,
                "ALTER TABLE t ON CLUSTER '{cluster}' ADD COLUMN c String", "timed out", null);

        assertEquals("ch-s1-r1", e.hostname());
        assertEquals(159, e.errorCode());
        assertEquals("timed out", e.getMessage());
    }
}
