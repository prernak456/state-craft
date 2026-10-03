package com.statecraft.controlplane.config;

import org.redisson.spring.starter.RedissonAutoConfigurationCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Makes Redisson's locks (including {@link org.redisson.api.RFencedLock}, used for per-deployment
 * leader election) wait for the lock's value to reach synced replicas before treating an
 * acquire/release as successful. Without this, a master failover right after a lock operation could
 * let a second client acquire the same lock before the first holder's state has propagated — a
 * split-brain window fencing tokens alone don't close, since it happens beneath the token check.
 * <p>
 * A no-op against the single-node Redis used in local dev/docker-compose (no replicas to sync to),
 * but takes effect automatically once pointed at a replicated deployment.
 */
@Configuration
public class RedissonLockConfig {

    @Bean
    public RedissonAutoConfigurationCustomizer replicaSyncedLocksCustomizer() {
        return config -> config.setCheckLockSyncedSlaves(true);
    }
}
