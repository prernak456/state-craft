package com.statecraft.controlplane.canary.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.RestClient;

/**
 * Runs the real client against a real HTTP server. An in-process mock of the HTTP client would have hidden
 * the bug this class exists for: the original client never sent a request at all, because the
 * {braces} in real PromQL were treated as URI template variables.
 */
class PrometheusClientTest {

    private HttpServer server;
    private final AtomicReference<String> rawQuery = new AtomicReference<>();

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    private PrometheusClient clientAnswering(int status, String body) throws Exception {
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext("/api/v1/query", exchange -> {
            rawQuery.set(exchange.getRequestURI().getRawQuery());
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        return new PrometheusClient(RestClient.builder(), "http://localhost:" + server.getAddress().getPort());
    }

    private static String vector(String value) {
        return "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":"
                + "[{\"metric\":{},\"value\":[1760000000.0,\"" + value + "\"]}]}}";
    }

    @Test
    void realPromQlReachesTheServerIntactAndParsesAsAValue() throws Exception {
        PrometheusClient client = clientAnswering(200, vector("42.5"));

        MetricSample sample = client.query(PromQueries.canaryP99LatencyMs("workload-service"));

        assertThat(sample).isEqualTo(new MetricSample.Value(42.5));
        String decoded = URLDecoder.decode(rawQuery.get().substring("query=".length()), StandardCharsets.UTF_8);
        assertThat(decoded).isEqualTo(PromQueries.canaryP99LatencyMs("workload-service"));
    }

    @Test
    void errorRateQueryWithRegexMatcherAlsoSurvivesEncoding() throws Exception {
        PrometheusClient client = clientAnswering(200, vector("0.01"));

        assertThat(client.query(PromQueries.canaryErrorRate("workload-service"))).isEqualTo(new MetricSample.Value(0.01));
        String decoded = URLDecoder.decode(rawQuery.get().substring("query=".length()), StandardCharsets.UTF_8);
        assertThat(decoded).contains("status=~\"5..\"").contains("or vector(0)");
    }

    @Test
    void emptyResultIsNoData() throws Exception {
        PrometheusClient client = clientAnswering(200,
                "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[]}}");

        assertThat(client.query("anything")).isInstanceOf(MetricSample.NoData.class);
    }

    @Test
    void nanAndInfinityAreNoDataNotValues() throws Exception {
        assertThat(clientAnswering(200, vector("NaN")).query("q")).isInstanceOf(MetricSample.NoData.class);
        server.stop(0);
        assertThat(clientAnswering(200, vector("+Inf")).query("q")).isInstanceOf(MetricSample.NoData.class);
    }

    @Test
    void httpErrorIsUnavailable() throws Exception {
        assertThat(clientAnswering(500, "{\"status\":\"error\"}").query("q")).isInstanceOf(MetricSample.Unavailable.class);
    }

    @Test
    void errorStatusInsideA200IsUnavailable() throws Exception {
        PrometheusClient client = clientAnswering(200, "{\"status\":\"error\",\"errorType\":\"bad_data\",\"error\":\"parse error\"}");

        assertThat(client.query("q")).isInstanceOf(MetricSample.Unavailable.class);
    }

    @Test
    void malformedBodyIsUnavailable() throws Exception {
        assertThat(clientAnswering(200, "this is not json").query("q")).isInstanceOf(MetricSample.Unavailable.class);
    }

    @Test
    void unreachableServerIsUnavailable() throws Exception {
        clientAnswering(200, vector("1"));
        int closedPort = server.getAddress().getPort();
        server.stop(0);

        PrometheusClient dead = new PrometheusClient(RestClient.builder(), "http://localhost:" + closedPort);

        assertThat(dead.query("q")).isInstanceOf(MetricSample.Unavailable.class);
    }
}
