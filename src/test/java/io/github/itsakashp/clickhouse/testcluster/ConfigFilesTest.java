package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.itsakashp.clickhouse.testcluster.ConfigFiles.Server;
import java.io.StringReader;
import java.time.Duration;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.w3c.dom.Document;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;

class ConfigFilesTest {

    private static final List<Server> TWO_BY_TWO =
            List.of(new Server(1, 1), new Server(1, 2), new Server(2, 1), new Server(2, 2));

    private static String serverConfig(Server self, Duration keeperSessionTimeout) {
        return ConfigFiles.server(self, TWO_BY_TWO, "orders", "s3cret", keeperSessionTimeout, 1024);
    }

    private static String serverConfig(Server self) {
        return serverConfig(self, Duration.ofSeconds(10));
    }

    // ---------------------------------------------------------------- servers

    @Test
    void listsEveryReplicaUnderItsShard() {
        String config = serverConfig(new Server(1, 1));

        assertEquals("2", xpath(config, "count(//remote_servers/orders/shard)"));
        assertEquals(List.of("ch-s1-r1", "ch-s1-r2"), texts(config, "//orders/shard[1]/replica/host"));
        assertEquals(List.of("ch-s2-r1", "ch-s2-r2"), texts(config, "//orders/shard[2]/replica/host"));
        assertEquals(List.of("9000", "9000", "9000", "9000"), texts(config, "//orders/shard/replica/port"));
        assertEquals(List.of("true", "true"), texts(config, "//orders/shard/internal_replication"));
        assertEquals("s3cret", xpath(config, "//orders/secret"));
    }

    @Test
    void replacesTheClusterTheImageShips() {
        assertEquals("1", xpath(serverConfig(new Server(1, 1)), "/clickhouse/remote_servers/@replace"));
    }

    @Test
    void usesOneNameForTheHostnameTheReplicaMacroAndReplication() {
        String config = serverConfig(new Server(2, 1));

        assertEquals("orders", xpath(config, "/clickhouse/macros/cluster"));
        assertEquals("2", xpath(config, "/clickhouse/macros/shard"));
        assertEquals("ch-s2-r1", xpath(config, "/clickhouse/macros/replica"));
        assertEquals("ch-s2-r1", xpath(config, "/clickhouse/interserver_http_host"));
    }

    @Test
    void listensOnEveryInterface() {
        assertEquals(List.of("0.0.0.0"),
                texts(serverConfig(new Server(1, 1)), "/clickhouse/listen_host[not(@remove)]"));
    }

    @Test
    void logsToTheConsoleOnly() {
        String config = serverConfig(new Server(1, 1));

        assertEquals("1", xpath(config, "/clickhouse/logger/console"));
        assertEquals("1", xpath(config, "/clickhouse/logger/log/@remove"));
        assertEquals("1", xpath(config, "/clickhouse/logger/errorlog/@remove"));
    }

    @Test
    void turnsOffNoisySystemLogsButKeepsTheQueryLog() {
        String config = serverConfig(new Server(1, 1));

        for (String log : List.of("trace_log", "metric_log", "text_log", "processors_profile_log")) {
            assertEquals("1", xpath(config, "/clickhouse/" + log + "/@remove"), log);
        }
        assertFalse(config.contains("<query_log"));
    }

    @Test
    void setsTheMemoryLimitInBytes() {
        assertEquals("1073741824",
                xpath(serverConfig(new Server(1, 1)), "/clickhouse/max_server_memory_usage"));
    }

    @Test
    void putsDdlTasksWhereTheReadmeSays() {
        assertEquals("/clickhouse/task_queue/ddl",
                xpath(serverConfig(new Server(1, 1)), "/clickhouse/distributed_ddl/path"));
    }

    // ---------------------------------------------------------------- Keeper sessions

    @ParameterizedTest
    @CsvSource({"1000, 1000", "3000, 3000", "10000, 10000", "60000, 10000"})
    void neverLetsOneKeeperRequestOutliveTheSession(long sessionMs, String operationMs) {
        String config = serverConfig(new Server(1, 1), Duration.ofMillis(sessionMs));

        assertEquals("keeper", xpath(config, "/clickhouse/zookeeper/node/host"));
        assertEquals("9181", xpath(config, "/clickhouse/zookeeper/node/port"));
        assertEquals(String.valueOf(sessionMs), xpath(config, "/clickhouse/zookeeper/session_timeout_ms"));
        assertEquals(operationMs, xpath(config, "/clickhouse/zookeeper/operation_timeout_ms"));
    }

    @ParameterizedTest
    @ValueSource(longs = {1_000, 3_000, 10_000, 100_000, 600_000})
    void keeperGrantsTheTimeoutTheServersAskFor(long sessionMs) {
        String config = ConfigFiles.keeper(Duration.ofMillis(sessionMs));
        String settings = "/clickhouse/keeper_server/coordination_settings";

        assertTrue(Long.parseLong(xpath(config, settings + "/min_session_timeout_ms")) <= sessionMs);
        assertTrue(Long.parseLong(xpath(config, settings + "/session_timeout_ms")) >= sessionMs);
    }

    @Test
    void keeperListensOnEveryInterfaceAndLogsToTheConsole() {
        String config = ConfigFiles.keeper(Duration.ofSeconds(10));

        assertEquals("0.0.0.0", xpath(config, "/clickhouse/listen_host"));
        assertEquals("9181", xpath(config, "/clickhouse/keeper_server/tcp_port"));
        assertEquals("1", xpath(config, "/clickhouse/logger/console"));
    }

    // ---------------------------------------------------------------- users

    @Test
    void storesOnlyAHashOfThePassword() {
        String password = "<p&ss> \"it's\" ]]> \u00fc\u20ac";
        String config = ConfigFiles.users("app", password, Duration.ofSeconds(5));

        // printf '%s' "$password" | sha256sum
        assertEquals("d4e9f5182ed3378322928333ae6bde86add799b173e557711324699544c90f02",
                xpath(config, "/clickhouse/users/app/password_sha256_hex"));
        assertFalse(config.contains("it's"));
    }

    @Test
    void acceptsAnEmptyPassword() {
        assertEquals("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                xpath(ConfigFiles.users("app", "", Duration.ofSeconds(5)),
                        "/clickhouse/users/app/password_sha256_hex"));
    }

    @Test
    void keepsTheImagesDefaultUserInsideItsContainer() {
        assertEquals(List.of("::1", "127.0.0.1"), texts(
                ConfigFiles.users("app", "", Duration.ofSeconds(5)),
                "/clickhouse/users/default/networks[@replace]/ip"));
    }

    @Test
    void canMakeDefaultTheClustersUser() {
        String config = ConfigFiles.users("default", "", Duration.ofSeconds(5));

        assertEquals("1", xpath(config, "count(/clickhouse/users/default)"));
        assertEquals("::/0", xpath(config, "/clickhouse/users/default/networks/ip"));
    }

    @ParameterizedTest
    @CsvSource({"PT1S, 1", "PT1.000000001S, 2", "PT1.5S, 2", "PT5S, 5", "PT3M, 180"})
    void roundsTheDdlTimeoutUpToWholeSeconds(Duration timeout, String seconds) {
        assertEquals(seconds, xpath(ConfigFiles.users("app", "", timeout),
                "/clickhouse/profiles/default/distributed_ddl_task_timeout"));
    }

    // ---------------------------------------------------------------- file order

    @Test
    void filesApplyInTheOrderImageThenGeneratedThenUser() {
        List<String> userFiles = IntStream.of(0, 1, 2, 10, 11, 100)
                .mapToObj(i -> ConfigFiles.userPath("config.d", i))
                .toList();
        List<String> expected = Stream.concat(
                Stream.of("/etc/clickhouse-server/config.d/docker_related_config.xml",
                        ConfigFiles.generatedPath("config.d")),
                userFiles.stream()).toList();

        assertEquals(expected, expected.stream().sorted().toList());
    }

    // ---------------------------------------------------------------- helpers

    private static String xpath(String xml, String expression) {
        try {
            return XPathFactory.newInstance().newXPath().evaluate(expression, parse(xml));
        } catch (Exception e) {
            throw new AssertionError(expression + " on:\n" + xml, e);
        }
    }

    private static List<String> texts(String xml, String expression) {
        try {
            NodeList nodes = (NodeList) XPathFactory.newInstance().newXPath()
                    .evaluate(expression, parse(xml), XPathConstants.NODESET);
            return IntStream.range(0, nodes.getLength()).mapToObj(i -> nodes.item(i).getTextContent()).toList();
        } catch (Exception e) {
            throw new AssertionError(expression + " on:\n" + xml, e);
        }
    }

    private static Document parse(String xml) throws Exception {
        return DocumentBuilderFactory.newInstance().newDocumentBuilder()
                .parse(new InputSource(new StringReader(xml)));
    }
}
