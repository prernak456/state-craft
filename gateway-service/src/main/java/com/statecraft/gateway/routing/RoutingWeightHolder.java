package com.statecraft.gateway.routing;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.stereotype.Component;

/**
 * The gateway's local copy of the current routing weight. Request threads only ever call
 * {@link #current()}; the single writer path is {@link #offer}, which is a compare-and-set loop that
 * only installs an update whose version is strictly newer than the one held. That makes delivery
 * order irrelevant: a delayed, duplicated, or replayed message (Pub/Sub and the periodic resync can
 * both deliver the same update) can never move the weight backwards.
 */
@Component
public class RoutingWeightHolder {

    private final AtomicReference<RoutingWeight> weight = new AtomicReference<>(RoutingWeight.INITIAL);
    private final Counter applied;
    private final Counter stale;

    public RoutingWeightHolder(MeterRegistry registry) {
        this.applied = Counter.builder("statecraft.gateway.weight.updates").tag("result", "applied")
                .description("Weight updates installed").register(registry);
        this.stale = Counter.builder("statecraft.gateway.weight.updates").tag("result", "stale")
                .description("Weight updates ignored because a newer or equal version was already held").register(registry);
        Gauge.builder("statecraft.gateway.canary.weight.percent", weight, w -> w.get().canaryPercent())
                .description("Share of traffic currently routed to the canary").register(registry);
        Gauge.builder("statecraft.gateway.canary.weight.version", weight, w -> w.get().version())
                .description("Version of the weight update currently in force").register(registry);
    }

    public RoutingWeight current() {
        return weight.get();
    }

    /** @return true if {@code candidate} was installed, false if it was stale or a duplicate */
    public boolean offer(RoutingWeight candidate) {
        while (true) {
            RoutingWeight held = weight.get();
            if (candidate.version() <= held.version()) {
                stale.increment();
                return false;
            }
            if (weight.compareAndSet(held, candidate)) {
                applied.increment();
                return true;
            }
        }
    }
}
