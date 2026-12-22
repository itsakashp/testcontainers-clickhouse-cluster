package io.github.itsakashp.clickhouse.testcluster;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Stand-in servers for what a healthy, failing or frozen ClickHouse looks like over HTTP. */
@Timeout(10)
class HttpSqlTest {

    private static final Duration SHORT = Duration.ofMillis(300);

    private final HttpSql http = new HttpSql("ch-s1-r1", "test", "p:a<s&s\"\u20ac");

    @Test
    void sendsTheStatementCredentialsAndSettings() throws IOException {
        AtomicReference<String> seen = new AtomicReference<>();
        String result = withServer(200, "1\n2\n", seen, url ->
                http.run(url, "SELECT '\u20ac'", Duration.ofSeconds(5), Map.of("receive_timeout", "7")));

        assertEquals("1\n2", result, "only the final newline goes");
        assertEquals("POST /?default_format=TabSeparated&http_wait_end_of_query=1&receive_timeout=7 "
                + "Basic " + Base64.getEncoder().encodeToString("test:p:a<s&s\"\u20ac".getBytes(UTF_8))
                + " SELECT '\u20ac'", seen.get());
    }

    @Test
    void reportsClickHousesErrorCode() throws IOException {
        ClusterQueryException e = withServer(404, "Code: 60. DB::Exception: Unknown table\n", null, url ->
                assertThrows(ClusterQueryException.class,
                        () -> http.run(url, "SELECT * FROM nope", Duration.ofSeconds(5), Map.of())));

        assertEquals(60, e.errorCode());
        assertEquals("ch-s1-r1", e.hostname());
        assertEquals("SELECT * FROM nope", e.sql());
        assertEquals("Query failed on ch-s1-r1: Code: 60. DB::Exception: Unknown table", e.getMessage());
    }

    /** What a paused container looks like: the kernel accepts the connection and nobody reads it. */
    @Test
    void givesUpOnAServerThatNeverAnswers() throws IOException {
        try (ServerSocket paused = new ServerSocket(0, 5, InetAddress.getLoopbackAddress())) {
            assertTimesOut(paused);
        }
    }

    @Test
    void givesUpOnAServerThatFreezesHalfwayThroughItsAnswer() throws IOException {
        try (ServerSocket frozen = new ServerSocket(0, 5, InetAddress.getLoopbackAddress())) {
            CompletableFuture<Socket> connection = CompletableFuture.supplyAsync(() -> {
                try {
                    Socket socket = frozen.accept();
                    socket.getOutputStream().write(
                            "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n1\n2\n".getBytes(UTF_8));
                    return socket;
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            });
            assertTimesOut(frozen);
            connection.join().close();
        }
    }

    @Test
    void reportsAServerThatIsNotThere() throws IOException {
        String url;
        try (ServerSocket unused = new ServerSocket(0, 5, InetAddress.getLoopbackAddress())) {
            url = url(unused.getLocalPort());
        }

        ClusterQueryException e = assertThrows(ClusterQueryException.class,
                () -> http.run(url, "SELECT 1", Duration.ofSeconds(5), Map.of()));

        assertEquals(ClusterQueryException.NO_ERROR_CODE, e.errorCode());
        assertTrue(e.getMessage().startsWith("Can't reach ch-s1-r1: "), e.getMessage());
    }

    private void assertTimesOut(ServerSocket server) {
        ClusterQueryException e = assertThrows(ClusterQueryException.class,
                () -> http.run(url(server.getLocalPort()), "SELECT 1", SHORT, Map.of()));

        assertEquals(ClusterQueryException.NO_ERROR_CODE, e.errorCode());
        assertEquals("ch-s1-r1 didn't answer within 0.3 s", e.getMessage());
    }

    private interface Call<T> {
        T to(String url);
    }

    /** Answers every request the same way and records the last one. */
    private static <T> T withServer(int status, String body, AtomicReference<String> seen, Call<T> call)
            throws IOException {
        HttpServer server = HttpServer.create(
                new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            String sql = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
            if (seen != null) {
                seen.set(exchange.getRequestMethod() + " " + exchange.getRequestURI() + " "
                        + exchange.getRequestHeaders().getFirst("Authorization") + " " + sql);
            }
            if (status != 200) {
                exchange.getResponseHeaders().set("X-ClickHouse-Exception-Code", "60");
            }
            byte[] bytes = body.getBytes(UTF_8);
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        try {
            return call.to(url(server.getAddress().getPort()));
        } finally {
            server.stop(0);
        }
    }

    private static String url(int port) {
        return "http://" + InetAddress.getLoopbackAddress().getHostAddress() + ":" + port;
    }
}
