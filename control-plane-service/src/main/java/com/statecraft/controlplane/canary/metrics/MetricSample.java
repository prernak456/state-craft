package com.statecraft.controlplane.canary.metrics;

/**
 * Outcome of a single Prometheus instant query. The three cases need different reactions from the
 * control loop, which is why this is not just an {@code Optional<Double>}: "Prometheus answered but
 * has nothing for the canary yet" (normal before any traffic reaches it) is not the same as
 * "Prometheus could not be reached or understood" (never safe to ramp through).
 */
public sealed interface MetricSample {

    /** Prometheus returned a finite number. */
    record Value(double value) implements MetricSample {
    }

    /** Prometheus answered, but the query matched no series or evaluated to NaN or infinity. */
    record NoData() implements MetricSample {
    }

    /** The request failed, or the response was an error or could not be parsed. */
    record Unavailable(String reason) implements MetricSample {
    }
}
