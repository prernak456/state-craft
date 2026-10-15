package com.statecraft.gateway.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.statecraft.common.messaging.CanaryWeightUpdate;
import com.statecraft.common.messaging.RedisChannels;
import com.statecraft.gateway.routing.RoutingWeight;
import com.statecraft.gateway.routing.RoutingWeightHolder;
import jakarta.annotation.PostConstruct;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Keeps {@link RoutingWeightHolder} current from two sources that both feed the same
 * version-guarded {@code offer}:
 * <ul>
 *   <li>Redis Pub/Sub, the fast path: a published update takes effect in milliseconds.</li>
 *   <li>The current-weight key, the source of truth: read once at startup (so a restarted gateway
 *       does not sit at 0% until the next publish) and then on a timer (so an update missed during a
 *       Redis reconnect is picked up anyway, since Pub/Sub does not replay).</li>
 * </ul>
 * Because the holder ignores anything not strictly newer, receiving the same update from both
 * paths, or an old one late, is harmless. Both paths run on Redisson/scheduler threads, never on a
 * Netty request thread.
 */
@Component
public class WeightSynchronizer {

    private static final Logger log = LoggerFactory.getLogger(WeightSynchronizer.class);

    private final RedissonClient redissonClient;
    private final RoutingWeightHolder weightHolder;
    private final ObjectMapper objectMapper;

    public WeightSynchronizer(RedissonClient redissonClient, RoutingWeightHolder weightHolder, ObjectMapper objectMapper) {
        this.redissonClient = redissonClient;
        this.weightHolder = weightHolder;
        this.objectMapper = objectMapper;
    }

    @PostConstruct
    void start() {
        // Subscribe first, then read the key: anything published in between is caught by the
        // listener, and anything already stored is caught by the read.
        redissonClient.getTopic(RedisChannels.CANARY_WEIGHT_UPDATES, StringCodec.INSTANCE)
                .addListener(String.class, (channel, json) -> apply(json, "pubsub"));
        log.info("Subscribed to Redis channel '{}'", RedisChannels.CANARY_WEIGHT_UPDATES);
        resync();
    }

    @Scheduled(fixedDelayString = "${statecraft.weight.resync-interval-ms:10000}")
    void resync() {
        try {
            String json = redissonClient.<String>getBucket(RedisChannels.CANARY_WEIGHT_CURRENT, StringCodec.INSTANCE).get();
            if (json != null) {
                apply(json, "resync");
            }
        } catch (RuntimeException e) {
            log.warn("Could not read the current canary weight from Redis; keeping the held weight", e);
        }
    }

    private void apply(String json, String source) {
        try {
            CanaryWeightUpdate update = objectMapper.readValue(json, CanaryWeightUpdate.class);
            if (weightHolder.offer(RoutingWeight.from(update))) {
                log.info("Canary weight now {}% (version {}, reason={}, via {})",
                        update.canaryWeightPercent(), update.version(), update.reason(), source);
            } else {
                log.debug("Ignored canary weight update version {} via {}: not newer than the one held", update.version(), source);
            }
        } catch (Exception e) {
            log.warn("Discarding malformed canary weight update from {}: {}", source, json, e);
        }
    }
}
