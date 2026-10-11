package com.statecraft.controlplane.canary.weight;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.statecraft.common.messaging.CanaryWeightUpdate;
import com.statecraft.common.messaging.RedisChannels;
import java.time.Instant;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** Publishes canary weight decisions on Redis Pub/Sub for every gateway-service instance to pick up. */
@Component
public class WeightPublisher {

    private static final Logger log = LoggerFactory.getLogger(WeightPublisher.class);

    private final RedissonClient redissonClient;
    private final ObjectMapper objectMapper;

    public WeightPublisher(RedissonClient redissonClient, ObjectMapper objectMapper) {
        this.redissonClient = redissonClient;
        this.objectMapper = objectMapper;
    }

    public void publish(int canaryWeightPercent, String reason) {
        var update = new CanaryWeightUpdate(canaryWeightPercent, reason, Instant.now());
        try {
            String json = objectMapper.writeValueAsString(update);
            long receivers = redissonClient.getTopic(RedisChannels.CANARY_WEIGHT_UPDATES, StringCodec.INSTANCE).publish(json);
            log.info("Published weight={}% reason={} to {} subscriber(s)", canaryWeightPercent, reason, receivers);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize canary weight update", e);
        }
    }
}
