package com.statecraft.controlplane.canary.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class PromQueriesTest {

    private static final String SERVICE_ID = "checkout-service";

    @Test
    void bothQueriesLookAtTheCanaryOnly() {
        assertThat(PromQueries.canaryP99LatencyMs(SERVICE_ID)).contains("workload_version=\"canary\"").doesNotContain("stable");
        assertThat(PromQueries.canaryErrorRate(SERVICE_ID)).contains("workload_version=\"canary\"").doesNotContain("stable");
    }

    @Test
    void bothQueriesScopeToTheGivenServiceOnly() {
        assertThat(PromQueries.canaryP99LatencyMs(SERVICE_ID)).contains("application=\"checkout-service\"");
        assertThat(PromQueries.canaryErrorRate(SERVICE_ID)).contains("application=\"checkout-service\"");
        assertThat(PromQueries.canaryP99LatencyMs("search-service")).contains("application=\"search-service\"")
                .doesNotContain("checkout-service");
    }

    @Test
    void aServiceIdWithQuotesOrBackslashesCannotBreakOutOfTheLabelMatcher() {
        String tricky = "weird\"service\\name";
        String query = PromQueries.canaryP99LatencyMs(tricky);

        assertThat(query).contains("application=\"weird\\\"service\\\\name\"");
    }

    @Test
    void everySelectorExcludesActuatorTrafficSoMonitoringIsNotMistakenForUsers() {
        // Counting selectors by their opening brace: every metric selector must carry the filter.
        for (String query : new String[] {PromQueries.canaryP99LatencyMs(SERVICE_ID), PromQueries.canaryErrorRate(SERVICE_ID)}) {
            int selectors = query.split("http_server_requests_seconds_", -1).length - 1;
            int filtered = query.split("uri!~\"/actuator\\.\\*\"", -1).length - 1;
            assertThat(selectors).as(query).isPositive();
            assertThat(filtered).as("selectors with the actuator filter in " + query).isEqualTo(selectors);
        }
    }

    @Test
    void theErrorRateFallsBackToZeroWhenThereAreNoFiveHundreds() {
        assertThat(PromQueries.canaryErrorRate(SERVICE_ID)).contains("or vector(0)");
    }

    @Test
    void p99ReadsHistogramBuckets() {
        assertThat(PromQueries.canaryP99LatencyMs(SERVICE_ID)).contains("histogram_quantile(0.99").contains("http_server_requests_seconds_bucket");
    }

    @Test
    void requestCountScopesToTheServiceAndFallsBackToZero() {
        String query = PromQueries.canaryRequestCount(SERVICE_ID);

        assertThat(query).contains("application=\"checkout-service\"").contains("or vector(0)");
    }
}
