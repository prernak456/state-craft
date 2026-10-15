package com.statecraft.controlplane.canary.weight;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.statecraft.common.messaging.CanaryWeightUpdate;
import com.statecraft.common.messaging.RedisChannels;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.Config;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/** Only Redis is needed, so the publisher is built by hand instead of booting the whole service. */
@Testcontainers
class WeightPublisherIntegrationTest {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    private static RedissonClient redisson;
    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();
    private WeightPublisher publisher;

    @BeforeAll
    static void connect() {
        Config config = new Config();
        config.useSingleServer().setAddress("redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379));
        redisson = Redisson.create(config);
    }

    @AfterAll
    static void disconnect() {
        redisson.shutdown();
    }

    @BeforeEach
    void freshState() {
        redisson.getKeys().flushall();
        publisher = new WeightPublisher(redisson, MAPPER);
    }

    private CanaryWeightUpdate storedCurrent() throws Exception {
        String json = redisson.<String>getBucket(RedisChannels.CANARY_WEIGHT_CURRENT, StringCodec.INSTANCE).get();
        return MAPPER.readValue(json, CanaryWeightUpdate.class);
    }

    @Test
    void versionsIncreaseByOneAndTheCurrentKeyHoldsTheLatestUpdate() throws Exception {
        CanaryWeightUpdate first = publisher.publish(10, "progressive-rollout");
        CanaryWeightUpdate second = publisher.publish(20, "progressive-rollout");
        CanaryWeightUpdate third = publisher.publish(0, "rollback:p99_latency_ms");

        assertThat(List.of(first.version(), second.version(), third.version())).containsExactly(1L, 2L, 3L);
        assertThat(storedCurrent()).isEqualTo(third);
        assertThat(third.canaryWeightPercent()).isZero();
        assertThat(third.reason()).isEqualTo("rollback:p99_latency_ms");
        assertThat(third.issuedAt()).isNotNull();
    }

    @Test
    void subscribersReceiveEveryUpdateInVersionOrder() {
        List<CanaryWeightUpdate> received = new CopyOnWriteArrayList<>();
        redisson.getTopic(RedisChannels.CANARY_WEIGHT_UPDATES, StringCodec.INSTANCE).addListener(String.class, (channel, json) -> {
            try {
                received.add(MAPPER.readValue(json, CanaryWeightUpdate.class));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });

        publisher.publish(10, "a");
        publisher.publish(25, "b");
        publisher.publish(50, "c");

        await().atMost(Duration.ofSeconds(5)).until(() -> received.size() == 3);
        assertThat(received).extracting(CanaryWeightUpdate::version).containsExactly(1L, 2L, 3L);
        assertThat(received).extracting(CanaryWeightUpdate::canaryWeightPercent).containsExactly(10, 25, 50);
    }

    @Test
    void currentIsEmptyBeforeAnyPublishThenReturnsTheLatestUpdate() {
        assertThat(publisher.current()).isEmpty();

        publisher.publish(10, "first");
        CanaryWeightUpdate latest = publisher.publish(30, "second");

        assertThat(publisher.current()).contains(latest);
    }

    @Test
    void anUnreadableStoredWeightIsReportedNotSilentlyTreatedAsEmpty() {
        redisson.<String>getBucket(RedisChannels.CANARY_WEIGHT_CURRENT, StringCodec.INSTANCE).set("garbage");

        assertThatThrownBy(() -> publisher.current()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void anOutOfRangeWeightIsRejectedBeforeRedisIsTouched() {
        assertThatThrownBy(() -> publisher.publish(101, "bad")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> publisher.publish(-1, "bad")).isInstanceOf(IllegalArgumentException.class);

        assertThat(redisson.getKeys().countExists(RedisChannels.CANARY_WEIGHT_VERSION, RedisChannels.CANARY_WEIGHT_CURRENT)).isZero();
        assertThat(publisher.publish(5, "ok").version()).isEqualTo(1L);
    }

    @Test
    void concurrentPublishersNeverShareOrSkipAVersionAndTheCurrentKeyEndsOnTheNewest() throws Exception {
        int threads = 8;
        int perThread = 25;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<List<Long>>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int weight = t * 10;
                futures.add(pool.submit(() -> {
                    List<Long> versions = new ArrayList<>();
                    for (int i = 0; i < perThread; i++) {
                        versions.add(publisher.publish(weight, "load").version());
                    }
                    return versions;
                }));
            }
            List<Long> all = new ArrayList<>();
            for (Future<List<Long>> future : futures) {
                all.addAll(future.get(30, TimeUnit.SECONDS));
            }

            assertThat(all).hasSize(threads * perThread);
            assertThat(all.stream().sorted().collect(Collectors.toList()))
                    .containsExactlyElementsOf(java.util.stream.LongStream.rangeClosed(1, threads * perThread).boxed().toList());
            assertThat(storedCurrent().version()).isEqualTo((long) threads * perThread);
        } finally {
            pool.shutdownNow();
        }
    }
}
