package com.statecraft.controlplane.canary.metrics;

/**
 * PromQL for the canary's SLOs. Assumes workload-service exposes Micrometer's default Spring MVC
 * timer ({@code http_server_requests_seconds_*}) and that Prometheus attaches a
 * {@code workload_version} label at scrape time (see docker/prometheus/prometheus.yml).
 */
public final class PromQueries {

    private static final String WINDOW = "1m";

    public static String canaryP99LatencyMs() {
        return "1000 * histogram_quantile(0.99, sum(rate(http_server_requests_seconds_bucket"
                + "{workload_version=\"canary\"}[" + WINDOW + "])) by (le))";
    }

    public static String canaryErrorRate() {
        return "sum(rate(http_server_requests_seconds_count{workload_version=\"canary\", status=~\"5..\"}[" + WINDOW + "]))"
                + " / sum(rate(http_server_requests_seconds_count{workload_version=\"canary\"}[" + WINDOW + "]))";
    }

    private PromQueries() {
    }
}
