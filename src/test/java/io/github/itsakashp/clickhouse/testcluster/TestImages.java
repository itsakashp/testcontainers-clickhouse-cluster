package io.github.itsakashp.clickhouse.testcluster;

/** The ClickHouse version the integration tests run on. Pick another with -Dclickhouse.version=26.3 */
final class TestImages {

    static final String SERVER =
            "clickhouse/clickhouse-server:" + System.getProperty("clickhouse.version", "26.8");

    private TestImages() {}
}
