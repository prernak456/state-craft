package com.statecraft.controlplane.canary.metrics;

import java.util.List;
import java.util.Map;

/** Minimal shape of a Prometheus HTTP API {@code /api/v1/query} response, instant-vector only. */
public record PrometheusQueryResponse(String status, Data data) {

    public record Data(String resultType, List<Result> result) {
    }

    public record Result(Map<String, String> metric, List<Object> value) {
    }
}
