package com.statecraft.gateway.routing;

import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Component;

/**
 * In-memory, thread-safe holder for the current canary traffic weight (0-100). Updated by
 * {@link com.statecraft.gateway.messaging.WeightSubscriber} whenever control-plane-service publishes
 * a new value on Redis Pub/Sub, and read on every request by {@link WeightedRoutingGlobalFilter}.
 */
@Component
public class CanaryWeightHolder {

    private final AtomicInteger canaryWeightPercent = new AtomicInteger(0);

    public int getWeight() {
        return canaryWeightPercent.get();
    }

    public void setWeight(int weightPercent) {
        canaryWeightPercent.set(weightPercent);
    }
}
