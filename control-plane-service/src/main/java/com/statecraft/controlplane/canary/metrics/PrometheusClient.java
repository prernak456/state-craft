package com.statecraft.controlplane.canary.metrics;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;

/** Thin client over Prometheus's HTTP query API, used to read the canary's live SLO metrics. */
@Component
public class PrometheusClient {

    private static final Logger log = LoggerFactory.getLogger(PrometheusClient.class);

    private final WebClient webClient;

    public PrometheusClient(WebClient.Builder webClientBuilder, @Value("${statecraft.prometheus.base-url}") String baseUrl) {
        this.webClient = webClientBuilder.baseUrl(baseUrl).build();
    }

    /** Runs an instant PromQL query and returns its first result's scalar value, if any. */
    public Optional<Double> queryScalar(String promQl) {
        try {
            PrometheusQueryResponse response = webClient.get()
                    .uri(uriBuilder -> uriBuilder.path("/api/v1/query").queryParam("query", promQl).build())
                    .retrieve()
                    .bodyToMono(PrometheusQueryResponse.class)
                    .block(Duration.ofSeconds(5));

            if (response == null || response.data() == null) {
                return Optional.empty();
            }
            List<PrometheusQueryResponse.Result> results = response.data().result();
            if (results == null || results.isEmpty()) {
                return Optional.empty();
            }
            List<Object> sample = results.get(0).value(); // [epochSeconds, "stringValue"]
            if (sample == null || sample.size() < 2) {
                return Optional.empty();
            }
            return Optional.of(Double.parseDouble(String.valueOf(sample.get(1))));
        } catch (Exception e) {
            log.warn("Prometheus query failed: {}", promQl, e);
            return Optional.empty();
        }
    }
}
