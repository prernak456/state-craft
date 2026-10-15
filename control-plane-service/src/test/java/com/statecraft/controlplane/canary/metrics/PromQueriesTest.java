package com.statecraft.controlplane.canary.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class PromQueriesTest {

    @Test
    void bothQueriesLookAtTheCanaryOnly() {
        assertThat(PromQueries.canaryP99LatencyMs()).contains("workload_version=\"canary\"").doesNotContain("stable");
        assertThat(PromQueries.canaryErrorRate()).contains("workload_version=\"canary\"").doesNotContain("stable");
    }

    @Test
    void everySelectorExcludesActuatorTrafficSoMonitoringIsNotMistakenForUsers() {
        // Counting selectors by their opening brace: every metric selector must carry the filter.
        for (String query : new String[] {PromQueries.canaryP99LatencyMs(), PromQueries.canaryErrorRate()}) {
            int selectors = query.split("http_server_requests_seconds_", -1).length - 1;
            int filtered = query.split("uri!~\"/actuator\\.\\*\"", -1).length - 1;
            assertThat(selectors).as(query).isPositive();
            assertThat(filtered).as("selectors with the actuator filter in " + query).isEqualTo(selectors);
        }
    }

    @Test
    void theErrorRateFallsBackToZeroWhenThereAreNoFiveHundreds() {
        assertThat(PromQueries.canaryErrorRate()).contains("or vector(0)");
    }

    @Test
    void p99ReadsHistogramBuckets() {
        assertThat(PromQueries.canaryP99LatencyMs()).contains("histogram_quantile(0.99").contains("http_server_requests_seconds_bucket");
    }
}
