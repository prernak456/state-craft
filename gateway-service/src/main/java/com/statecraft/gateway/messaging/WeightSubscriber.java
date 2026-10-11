package com.statecraft.gateway.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.statecraft.common.messaging.CanaryWeightUpdate;
import com.statecraft.common.messaging.RedisChannels;
import com.statecraft.gateway.routing.CanaryWeightHolder;
import jakarta.annotation.PostConstruct;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Subscribes to {@link RedisChannels#CANARY_WEIGHT_UPDATES} and pushes every update into
 * {@link CanaryWeightHolder}. Redisson invokes listeners on its own event-loop threads, so this
 * never blocks a gateway request thread.
 */
@Component
public class WeightSubscriber {

    private static final Logger log = LoggerFactory.getLogger(WeightSubscriber.class);

    private final RedissonClient redissonClient;
    private final CanaryWeightHolder weightHolder;
    private final ObjectMapper objectMapper;

    public WeightSubscriber(RedissonClient redissonClient, CanaryWeightHolder weightHolder, ObjectMapper objectMapper) {
        this.redissonClient = redissonClient;
        this.weightHolder = weightHolder;
        this.objectMapper = objectMapper;
    }

    @PostConstruct
    public void subscribe() {
        redissonClient.getTopic(RedisChannels.CANARY_WEIGHT_UPDATES, StringCodec.INSTANCE)
                .addListener(String.class, (channel, json) -> onMessage(json));
        log.info("Subscribed to Redis channel '{}'", RedisChannels.CANARY_WEIGHT_UPDATES);
    }

    private void onMessage(String json) {
        try {
            CanaryWeightUpdate update = objectMapper.readValue(json, CanaryWeightUpdate.class);
            weightHolder.setWeight(update.canaryWeightPercent());
            log.info("Canary weight updated to {}% (reason={})", update.canaryWeightPercent(), update.reason());
        } catch (Exception e) {
            log.warn("Discarding malformed canary weight update: {}", json, e);
        }
    }
}
