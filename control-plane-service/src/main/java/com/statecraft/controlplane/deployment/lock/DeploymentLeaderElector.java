package com.statecraft.controlplane.deployment.lock;

import com.statecraft.controlplane.deployment.exception.DeploymentLockUnavailableException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.redisson.api.RFencedLock;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Component;

/**
 * Acquires a short-lived, per-deployment leader lock and the fencing token that comes with it.
 * <p>
 * Scoped to a single deployment ({@code statecraft:leader:lock:<deployment-id>}) and held only for
 * the duration of one state transition — never a single long-lived leader across the whole control
 * plane. That means unrelated deployments never serialize behind each other, and multiple
 * control-plane-service instances can each be "leader" for different deployments at the same time.
 * {@link com.statecraft.controlplane.canary.evaluator.CanaryEvaluator} uses this same mechanism for
 * canary weight decisions too (Phase 3 step 6 retired the earlier design, which gated that job behind
 * one continuously-held global lock instead).
 * <p>
 * {@link RFencedLock} (Redisson's fenced lock) is used instead of a plain {@code RLock} because a
 * lock by itself only proves mutual exclusion at the moment it's checked — it doesn't stop a leader
 * that has already lost the lock (GC pause, network partition, zombie process) from completing a
 * write it started before losing it. The monotonically increasing fencing token returned here must
 * be carried through to the write itself ({@link com.statecraft.controlplane.deployment.repository.DeploymentRepository#applyFencedTransition}), which
 * rejects any token that isn't strictly greater than the last one applied.
 */
@Component
public class DeploymentLeaderElector {

    private static final String LOCK_KEY_PREFIX = "statecraft:leader:lock:";

    private final RedissonClient redissonClient;

    public DeploymentLeaderElector(RedissonClient redissonClient) {
        this.redissonClient = redissonClient;
    }

    /**
     * Blocks up to {@code waitTime} to acquire the lock for {@code deploymentId}, held for at most
     * {@code leaseTime} unless released first via {@link FencedLease#close()}. No watchdog renewal
     * is used here on purpose: this lock is meant to be held only briefly, for one transition, so if
     * the holder dies mid-transition the lease simply expires and a follower takes over — see
     * {@code DeploymentLeaderElectorFailoverTest}.
     *
     * @throws DeploymentLockUnavailableException if the lock isn't acquired within {@code waitTime}
     */
    public FencedLease acquire(String deploymentId, Duration waitTime, Duration leaseTime) {
        RFencedLock lock = redissonClient.getFencedLock(LOCK_KEY_PREFIX + deploymentId);
        Long token;
        try {
            token = lock.tryLockAndGetToken(waitTime.toMillis(), leaseTime.toMillis(), TimeUnit.MILLISECONDS);
        } catch (RuntimeException e) {
            throw new DeploymentLockUnavailableException(deploymentId);
        }
        if (token == null) {
            throw new DeploymentLockUnavailableException(deploymentId);
        }
        return new FencedLease(lock, token);
    }

    /** An acquired lock plus its fencing token; releases the lock when closed. */
    public record FencedLease(RFencedLock lock, long fencingToken) implements AutoCloseable {

        @Override
        public void close() {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }
}
