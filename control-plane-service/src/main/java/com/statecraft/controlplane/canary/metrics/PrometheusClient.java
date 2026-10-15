package com.statecraft.controlplane.canary.metrics;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

/**
 * Thin client over Prometheus's HTTP query API, used to read the canary's live SLO metrics.
 * <p>
 * Deliberately a blocking {@link RestClient} on the JDK's HTTP client, not a reactive {@code WebClient}:
 * this is a blocking servlet app that waits on every answer anyway. Reactor Netty would add a global
 * event-loop resource whose shutdown hook (ReactorResourceFactory.stop) was observed hanging for over
 * 100 seconds on SIGTERM, during which the process kept renewing the leader lease and so blocked
 * failover.
 */
@Component
public class PrometheusClient {

    private static final Logger log = LoggerFactory.getLogger(PrometheusClient.class);
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final RestClient restClient;

    public PrometheusClient(RestClient.Builder restClientBuilder, @Value("${statecraft.prometheus.base-url}") String baseUrl) {
        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().connectTimeout(TIMEOUT).build());
        requestFactory.setReadTimeout(TIMEOUT);
        this.restClient = restClientBuilder.baseUrl(baseUrl).requestFactory(requestFactory).build();
    }

    /** Runs an instant PromQL query and classifies the first result as a value, no data, or unavailable. */
    public MetricSample query(String promQl) {
        try {
            PrometheusQueryResponse response = restClient.get()
                    // The query is passed as a URI variable, not inlined: PromQL is full of {braces},
                    // which Spring would otherwise try to expand as URI template variables.
                    .uri(uriBuilder -> uriBuilder.path("/api/v1/query").queryParam("query", "{promQl}").build(promQl))
                    .retrieve()
                    .body(PrometheusQueryResponse.class);
            return classify(response);
        } catch (Exception e) {
            log.warn("Prometheus query failed: {}", promQl, e);
            return new MetricSample.Unavailable(e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    static MetricSample classify(PrometheusQueryResponse response) {
        if (response == null || !"success".equals(response.status()) || response.data() == null) {
            return new MetricSample.Unavailable("Prometheus did not return a successful response");
        }
        List<PrometheusQueryResponse.Result> results = response.data().result();
        if (results == null || results.isEmpty()) {
            return new MetricSample.NoData();
        }
        List<Object> sample = results.get(0).value(); // [epochSeconds, "stringValue"]
        if (sample == null || sample.size() < 2) {
            return new MetricSample.Unavailable("Prometheus returned a sample without a value");
        }
        String raw = String.valueOf(sample.get(1));
        if (raw.equals("+Inf") || raw.equals("-Inf") || raw.equals("Inf")) {
            return new MetricSample.NoData(); // Prometheus spells infinity this way; Double.parseDouble would reject it
        }
        double value;
        try {
            value = Double.parseDouble(raw);
        } catch (NumberFormatException e) {
            return new MetricSample.Unavailable("Unparseable sample value: " + raw);
        }
        return Double.isFinite(value) ? new MetricSample.Value(value) : new MetricSample.NoData();
    }
}
