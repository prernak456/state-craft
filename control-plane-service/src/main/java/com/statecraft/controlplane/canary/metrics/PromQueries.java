package com.statecraft.controlplane.canary.metrics;

/**
 * PromQL for a deployment's canary SLOs. Assumes the deployed service exposes Micrometer's Spring
 * MVC timer ({@code http_server_requests_seconds_*}) with a histogram (see
 * {@code management.metrics.distribution.percentiles-histogram} in its application.yml; without it
 * there is no {@code _bucket} series and the P99 query can never return data), and tags its own
 * metrics with {@code workload_version} (stable/canary) and {@code application} (its
 * {@code spring.application.name}). A deployment's {@code serviceId} is assumed to match that
 * {@code application} tag value — the convention that actually scopes one deployment's traffic to
 * one deployment's query, instead of matching every canary across every deployed service at once.
 */
public final class PromQueries {

    private static final String WINDOW = "1m";

    private PromQueries() {
    }

    /**
     * Only real traffic counts, for only this deployment's own service. Prometheus scrapes
     * /actuator/prometheus on the canary every few seconds and Micrometer times those requests like
     * any other, so without the {@code uri} exclusion the canary would always have "traffic" (its own
     * monitoring), "no data" could never be observed, and the SLO would be judged on scrape latency
     * while no user had reached it. Without the {@code application} match, this would also pick up
     * every other deployment's canary traffic at once.
     */
    private static String canaryTraffic(String serviceId) {
        return "application=\"" + escape(serviceId) + "\", workload_version=\"canary\", uri!~\"/actuator.*\"";
    }

    public static String canaryP99LatencyMs(String serviceId) {
        return "1000 * histogram_quantile(0.99, sum(rate(http_server_requests_seconds_bucket"
                + "{" + canaryTraffic(serviceId) + "}[" + WINDOW + "])) by (le))";
    }

    /**
     * The numerator falls back to 0 when there are no 5xx series at all: without that, a perfectly
     * healthy canary (no errors, so no 5xx series exists) makes the whole ratio empty, which reads as
     * "no data" instead of "0% errors".
     */
    public static String canaryErrorRate(String serviceId) {
        return "(sum(rate(http_server_requests_seconds_count{" + canaryTraffic(serviceId) + ", status=~\"5..\"}[" + WINDOW + "])) or vector(0))"
                + " / sum(rate(http_server_requests_seconds_count{" + canaryTraffic(serviceId) + "}[" + WINDOW + "]))";
    }

    /**
     * Total canary request volume for this deployment over the window — the minimum-sample-size
     * guard's input, so a breach-looking ratio computed from a handful of requests doesn't trigger a
     * rollback before there's enough traffic to trust it.
     */
    public static String canaryRequestCount(String serviceId) {
        return "sum(increase(http_server_requests_seconds_count{" + canaryTraffic(serviceId) + "}[" + WINDOW + "])) or vector(0)";
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
