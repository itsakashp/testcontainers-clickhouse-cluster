package io.github.itsakashp.clickhouse.testcluster;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Runs SQL on one server over HTTP and turns every failure into a {@link ClusterQueryException}. */
final class HttpSql {

    // One client for the JVM, so clusters share its threads. A proxy configured for the JVM can't
    // reach a mapped port, so it's never used.
    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .proxy(HttpClient.Builder.NO_PROXY)
            .build();

    private final String hostname;
    private final String authorization;

    HttpSql(String hostname, String username, String password) {
        this.hostname = hostname;
        // Base64 rather than ClickHouse's own headers, which can't carry every character
        this.authorization = "Basic " + Base64.getEncoder()
                .encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Sends one statement and waits for the whole answer.
     *
     * @param url the server's HTTP endpoint
     * @param timeout covers everything from connecting to reading the last byte
     * @param settings ClickHouse settings for this statement only
     * @return the result as TabSeparated text, without the final newline
     */
    String run(String url, String sql, Duration timeout, Map<String, String> settings) {
        // Without http_wait_end_of_query, ON CLUSTER sends its 200 before it can fail.
        StringBuilder uri = new StringBuilder(url)
                .append("/?default_format=TabSeparated&http_wait_end_of_query=1");
        settings.forEach((name, value) -> uri.append('&').append(name).append('=')
                .append(URLEncoder.encode(value, StandardCharsets.UTF_8)));

        HttpRequest request = HttpRequest.newBuilder(URI.create(uri.toString()))
                .header("Authorization", authorization)
                .POST(HttpRequest.BodyPublishers.ofString(sql))
                .build();
        HttpResponse<String> response = send(request, sql, timeout);

        String body = response.body();
        if (response.statusCode() != 200) {
            int code = (int) response.headers().firstValueAsLong("X-ClickHouse-Exception-Code")
                    .orElse(ClusterQueryException.NO_ERROR_CODE);
            String detail = body.isBlank() ? "HTTP status " + response.statusCode() : body.strip();
            throw new ClusterQueryException(
                    hostname, code, sql, "Query failed on " + hostname + ": " + detail, null);
        }
        return body.endsWith("\n") ? body.substring(0, body.length() - 1) : body;
    }

    private HttpResponse<String> send(HttpRequest request, String sql, Duration timeout) {
        // HttpRequest.timeout() stops at the response headers. Waiting on the future covers the body.
        CompletableFuture<HttpResponse<String>> response =
                CLIENT.sendAsync(request, HttpResponse.BodyHandlers.ofString());
        try {
            return response.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            response.cancel(true); // closes the connection
            throw failure(sql, hostname + " didn't answer within " + Deadline.format(timeout), e);
        } catch (ExecutionException e) {
            throw failure(sql, "Can't reach " + hostname + ": " + e.getCause(), e.getCause());
        } catch (InterruptedException e) {
            response.cancel(true);
            Thread.currentThread().interrupt();
            throw failure(sql, "Interrupted while waiting for " + hostname, e);
        }
    }

    private ClusterQueryException failure(String sql, String message, Throwable cause) {
        return new ClusterQueryException(
                hostname, ClusterQueryException.NO_ERROR_CODE, sql, message, cause);
    }
}
