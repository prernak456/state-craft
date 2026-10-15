package com.statecraft.gateway.routing;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import org.junit.jupiter.api.Test;

class StickyBucketTest {

    @Test
    void sameKeyAlwaysGivesTheSameBucket() {
        int first = StickyBucket.of("user-42");
        for (int i = 0; i < 1_000; i++) {
            assertThat(StickyBucket.of("user-42")).isEqualTo(first);
        }
    }

    @Test
    void bucketsAreFixedAcrossProcessesAndReleases() {
        // Pinned values, computed with an independent implementation of the same algorithm. The
        // mapping must be identical on every gateway instance and across restarts and upgrades; if
        // these change, every user's side of the split silently reshuffles.
        assertThat(StickyBucket.of("alice")).isEqualTo(36);
        assertThat(StickyBucket.of("user-1")).isEqualTo(77);
        assertThat(StickyBucket.of("11111111-2222-3333-4444-555555555555")).isEqualTo(37);
        assertThat(StickyBucket.of("")).isEqualTo(26);
    }

    @Test
    void bucketsStayInRangeForAwkwardKeys() {
        for (String key : new String[] {"", " ", "\u0000", "😀", "a".repeat(10_000), "éèê"}) {
            assertThat(StickyBucket.of(key)).isBetween(0, 99);
        }
    }

    @Test
    void bucketsAreRoughlyUniform() {
        int samples = 200_000;
        int[] counts = new int[100];
        for (int i = 0; i < samples; i++) {
            counts[StickyBucket.of(UUID.randomUUID().toString())]++;
        }
        double expected = samples / 100.0;
        for (int bucket = 0; bucket < 100; bucket++) {
            assertThat(counts[bucket]).as("bucket %d", bucket).isBetween((int) (expected * 0.9), (int) (expected * 1.1));
        }
    }

    @Test
    void sequentialIdsDoNotClusterInOneRegion() {
        int canaryAtTen = 0;
        int n = 20_000;
        for (int i = 0; i < n; i++) {
            if (StickyBucket.of("user-" + i) < 10) {
                canaryAtTen++;
            }
        }
        assertThat(canaryAtTen / (double) n).isBetween(0.09, 0.11);
    }
}
