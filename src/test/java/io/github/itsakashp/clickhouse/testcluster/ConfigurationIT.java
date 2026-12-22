package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Builder settings and extra config files, on a cluster that changes most of them. */
@Testcontainers
class ConfigurationIT {

    @Container
    static final ClickHouseTestCluster cluster = ClickHouseTestCluster.builder(TestImages.SERVER)
            .shards(1)
            .replicas(1)
            .clusterName("orders")
            .credentials("app", "<p&ss> \"it's\" 100%: \\ \u00fc\u20ac")
            .ddlTaskTimeout(Duration.ofMillis(6500))
            .serverConfig("""
                    <clickhouse>
                        <max_server_memory_usage>3000000000</max_server_memory_usage>
                        <max_concurrent_queries>333</max_concurrent_queries>
                    </clickhouse>
                    """)
            .serverConfig("<clickhouse><max_concurrent_queries>444</max_concurrent_queries></clickhouse>")
            .usersConfig("<clickhouse><profiles><default><max_threads>3</max_threads></default></profiles></clickhouse>")
            .build();

    @Test
    void logsInWithAPasswordFullOfSpecialCharacters() {
        assertEquals("app", cluster.query("SELECT currentUser()"));
    }

    @Test
    void onlyLetsTheConfiguredUserIn() throws Exception {
        HttpRequest withoutCredentials = HttpRequest
                .newBuilder(URI.create(cluster.node(1, 1).httpUrl() + "/?query=SELECT+currentUser()"))
                .timeout(Duration.ofSeconds(10))
                .build();
        HttpResponse<String> response =
                HttpClient.newHttpClient().send(withoutCredentials, HttpResponse.BodyHandlers.ofString());

        assertEquals("194", response.headers().firstValue("X-ClickHouse-Exception-Code").orElse(""),
                response::body); // REQUIRED_PASSWORD
    }

    @Test
    void appliesBuilderSettings() {
        assertEquals("orders\torders", cluster.query(
                "SELECT getMacro('cluster'), arrayStringConcat(groupUniqArray(cluster)) FROM system.clusters"));
        assertEquals("7", cluster.query("SELECT getSetting('distributed_ddl_task_timeout')"));
    }

    @Test
    void extraConfigWinsOverGeneratedConfigAndEarlierFiles() {
        assertEquals("444\n3000000000", cluster.query("""
                SELECT value FROM system.server_settings
                WHERE name IN ('max_concurrent_queries', 'max_server_memory_usage') ORDER BY name
                """));
        assertEquals("3", cluster.query("SELECT getSetting('max_threads')"));
    }
}
