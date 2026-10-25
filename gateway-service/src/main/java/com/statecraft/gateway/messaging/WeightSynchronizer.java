package com.statecraft.gateway.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.statecraft.common.messaging.CanaryWeightUpdate;
import com.statecraft.common.messaging.RedisChannels;
import com.statecraft.gateway.routing.RoutingWeight;
import com.statecraft.gateway.routing.RoutingWeightHolder;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Keeps every registered deployment's {@link RoutingWeightHolder} current from two sources that
 * both feed the same version-guarded {@code offer}:
 * <ul>
 *   <li>Redis Pub/Sub, the fast path: a published update takes effect in milliseconds.</li>
 *   <li>The current-weight key, the source of truth: read once at registration (so a restarted
 *       gateway does not sit at 0% until the next publish) and then on a shared timer (so an update
 *       missed during a Redis reconnect is picked up anyway, since Pub/Sub does not replay).</li>
 * </ul>
 * Because each holder ignores anything not strictly newer, receiving the same update from both
 * paths, or an old one late, is harmless. One instance of this class, not one per deployment: routes
 * {@link #register} their own holder once (see
 * {@link com.statecraft.gateway.routing.WeightedRoutingGatewayFilterFactory#apply}), and the single
 * {@link #resyncAll} tick walks every registered deployment, so adding a tenth route costs one more
 * map entry, not a tenth scheduled job.
 */
@Component
public class WeightSynchronizer {

    private static final Logger log = LoggerFactory.getLogger(WeightSynchronizer.class);

    private final RedissonClient redissonClient;
    private final ObjectMapper objectMapper;
    private final Map<String, RoutingWeightHolder> holdersByDeployment = new ConcurrentHashMap<>();

    public WeightSynchronizer(RedissonClient redissonClient, ObjectMapper objectMapper) {
        this.redissonClient = redissonClient;
        this.objectMapper = objectMapper;
    }

    /**
     * Subscribes {@code holder} to its deployment's Pub/Sub channel, does an immediate resync read,
     * and enrolls it in the shared periodic resync. Idempotent per deployment id: registering the
     * same deployment twice (two routes naming the same id) replaces the subscription, which is
     * harmless since both would converge on the same version-guarded state anyway.
     */
    public void register(RoutingWeightHolder holder) {
        String deploymentId = holder.deploymentId();
        // Subscribe first, then read the key: anything published in between is caught by the
        // listener, and anything already stored is caught by the read.
        redissonClient.getTopic(RedisChannels.canaryWeightUpdatesChannel(deploymentId), StringCodec.INSTANCE)
                .addListener(String.class, (channel, json) -> apply(holder, json, "pubsub"));
        log.info("Subscribed to Redis channel '{}'", RedisChannels.canaryWeightUpdatesChannel(deploymentId));
        holdersByDeployment.put(deploymentId, holder);
        resync(holder);
    }

    /** The holder registered for this deployment, if any route has registered one. */
    public Optional<RoutingWeightHolder> holderFor(String deploymentId) {
        return Optional.ofNullable(holdersByDeployment.get(deploymentId));
    }

    @Scheduled(fixedDelayString = "${statecraft.weight.resync-interval-ms:10000}")
    void resyncAll() {
        holdersByDeployment.values().forEach(this::resync);
    }

    private void resync(RoutingWeightHolder holder) {
        try {
            String json = redissonClient.<String>getBucket(RedisChannels.canaryWeightCurrentKey(holder.deploymentId()), StringCodec.INSTANCE).get();
            if (json != null) {
                apply(holder, json, "resync");
            }
        } catch (RuntimeException e) {
            log.warn("Could not read the current canary weight for deployment {} from Redis; keeping the held weight", holder.deploymentId(), e);
        }
    }

    private void apply(RoutingWeightHolder holder, String json, String source) {
        try {
            CanaryWeightUpdate update = objectMapper.readValue(json, CanaryWeightUpdate.class);
            if (holder.offer(RoutingWeight.from(update))) {
                log.info("Canary weight for {} now {}% (version {}, reason={}, via {})",
                        holder.deploymentId(), update.canaryWeightPercent(), update.version(), update.reason(), source);
            } else {
                log.debug("Ignored canary weight update for {} version {} via {}: not newer than the one held",
                        holder.deploymentId(), update.version(), source);
            }
        } catch (Exception e) {
            log.warn("Discarding malformed canary weight update for {} from {}: {}", holder.deploymentId(), source, json, e);
        }
    }
}
