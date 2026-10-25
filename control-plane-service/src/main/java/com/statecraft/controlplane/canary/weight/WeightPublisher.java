package com.statecraft.controlplane.canary.weight;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.statecraft.common.messaging.CanaryWeightScripts;
import com.statecraft.common.messaging.CanaryWeightUpdate;
import com.statecraft.common.messaging.RedisChannels;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.redisson.api.RScript;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Publishes canary weight decisions, scoped per deployment, for every gateway-service instance
 * routing that deployment. One Lua script does three things atomically: stamp the update with the
 * next version for that deployment, store it as its current weight (so a gateway that starts late
 * can read it), and publish it on that deployment's own Pub/Sub channel. See
 * {@link CanaryWeightUpdate#version()} for why gateways order updates by that version.
 */
@Component
public class WeightPublisher {

    private static final Logger log = LoggerFactory.getLogger(WeightPublisher.class);

    private final RedissonClient redissonClient;
    private final ObjectMapper objectMapper;
    private final String publishScript = CanaryWeightScripts.publish();

    public WeightPublisher(RedissonClient redissonClient, ObjectMapper objectMapper) {
        this.redissonClient = redissonClient;
        this.objectMapper = objectMapper;
    }

    /** The latest published update for this deployment, if any. The source of truth gateways also resync from. */
    public Optional<CanaryWeightUpdate> current(String deploymentId) {
        String json = redissonClient.<String>getBucket(RedisChannels.canaryWeightCurrentKey(deploymentId), StringCodec.INSTANCE).get();
        if (json == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(objectMapper.readValue(json, CanaryWeightUpdate.class));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("The stored canary weight is unreadable: " + json, e);
        }
    }

    public CanaryWeightUpdate publish(String deploymentId, int canaryWeightPercent, String reason) {
        // Validates the range before anything is written to Redis.
        new CanaryWeightUpdate(deploymentId, canaryWeightPercent, reason, Instant.now(), 0);

        String message = redissonClient.getScript(StringCodec.INSTANCE).eval(
                RScript.Mode.READ_WRITE,
                publishScript,
                RScript.ReturnType.VALUE,
                List.of(RedisChannels.canaryWeightVersionKey(deploymentId), RedisChannels.canaryWeightCurrentKey(deploymentId)),
                deploymentId,
                String.valueOf(canaryWeightPercent),
                reason,
                Instant.now().toString(),
                RedisChannels.canaryWeightUpdatesChannel(deploymentId));

        try {
            CanaryWeightUpdate published = objectMapper.readValue(message, CanaryWeightUpdate.class);
            log.info("Published weight={}% reason={} version={} deployment={}", canaryWeightPercent, reason, published.version(), deploymentId);
            return published;
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Redis returned an unreadable weight update: " + message, e);
        }
    }
}
