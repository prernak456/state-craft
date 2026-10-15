package com.statecraft.controlplane.canary.metrics;

/**
 * PromQL for the canary's SLOs. Assumes workload-service exposes Micrometer's Spring MVC timer
 * ({@code http_server_requests_seconds_*}) with a histogram (see
 * {@code management.metrics.distribution.percentiles-histogram} in its application.yml; without it
 * there is no {@code _bucket} series and the P99 query can never return data) and tags its own
 * metrics with {@code workload_version}.
 */
public final class PromQueries {

    private static final String WINDOW = "1m";

    /**
     * Only real traffic counts. Prometheus scrapes /actuator/prometheus on the canary every few
     * seconds and Micrometer times those requests like any other, so without this filter the canary
     * would always have "traffic" (its own monitoring), "no data" could never be observed, and the SLO
     * would be judged on scrape latency while no user had reached it.
     */
    private static final String CANARY_TRAFFIC = "workload_version=\"canary\", uri!~\"/actuator.*\"";

    public static String canaryP99LatencyMs() {
        return "1000 * histogram_quantile(0.99, sum(rate(http_server_requests_seconds_bucket"
                + "{" + CANARY_TRAFFIC + "}[" + WINDOW + "])) by (le))";
    }

    /**
     * The numerator falls back to 0 when there are no 5xx series at all: without that, a perfectly
     * healthy canary (no errors, so no 5xx series exists) makes the whole ratio empty, which reads as
     * "no data" instead of "0% errors".
     */
    public static String canaryErrorRate() {
        return "(sum(rate(http_server_requests_seconds_count{" + CANARY_TRAFFIC + ", status=~\"5..\"}[" + WINDOW + "])) or vector(0))"
                + " / sum(rate(http_server_requests_seconds_count{" + CANARY_TRAFFIC + "}[" + WINDOW + "]))";
    }

    private PromQueries() {
    }
}
