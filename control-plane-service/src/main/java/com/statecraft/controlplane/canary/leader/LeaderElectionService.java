package com.statecraft.controlplane.canary.leader;

import com.statecraft.common.messaging.RedisChannels;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.redisson.RedissonRedLock;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Leader election via Redisson's RedLock so that only one control-plane-service instance decides
 * canary weights and drives the rollback saga at a time, even when several instances are running
 * for availability.
 * <p>
 * A single dedicated thread owns the lock for its whole lifetime: Redisson's reentrancy bookkeeping
 * is keyed by thread id, so acquiring and later checking/releasing the lock must happen on the same
 * thread. {@code tryLock(waitTime, -1, ...)} hands lease renewal to Redisson's watchdog, so the
 * lock is held for as long as this process is alive and reachable, without manual heartbeats.
 * <p>
 * This wraps a single Redis instance's lock in a {@link RedissonRedLock}. In production, pass
 * {@code RLock}s from independent Redis nodes/sentinels to get real Redlock fault tolerance.
 * <p>
 * Note: Redisson has deprecated {@code RedissonRedLock} upstream (the Redlock algorithm's
 * correctness under clock drift/GC pauses is disputed — see Redisson's and Martin Kleppmann's
 * writeups), and now points users at {@code RedissonMultiLock} instead. It's used here anyway
 * because the project spec calls for it by name; swap in {@code RedissonMultiLock} if you want the
 * currently-recommended API with the same construction pattern.
 */
@Service
public class LeaderElectionService {

    private static final Logger log = LoggerFactory.getLogger(LeaderElectionService.class);
    private static final long RETRY_DELAY_MS = 2_000;
    private static final long ACQUIRE_WAIT_SECONDS = 2;

    private final RedissonClient redissonClient;
    private final AtomicBoolean leader = new AtomicBoolean(false);
    private volatile boolean running;
    private Thread electionThread;

    public LeaderElectionService(RedissonClient redissonClient) {
        this.redissonClient = redissonClient;
    }

    public boolean isLeader() {
        return leader.get();
    }

    @PostConstruct
    void start() {
        running = true;
        electionThread = new Thread(this::runElectionLoop, "control-plane-leader-election");
        electionThread.setDaemon(true);
        electionThread.start();
    }

    @PreDestroy
    void stop() {
        running = false;
        if (electionThread != null) {
            electionThread.interrupt();
        }
    }

    @SuppressWarnings("deprecation") // RedissonRedLock is deprecated upstream (see class javadoc) but explicitly requested by the project spec
    private void runElectionLoop() {
        RLock lock = redissonClient.getLock(RedisChannels.CONTROL_PLANE_LEADER_LOCK);
        RedissonRedLock redLock = new RedissonRedLock(lock);

        while (running) {
            try {
                boolean acquired = redLock.tryLock(ACQUIRE_WAIT_SECONDS, -1, TimeUnit.SECONDS);
                if (acquired) {
                    leader.set(true);
                    log.info("Acquired control-plane leader lock");
                    holdUntilLost(redLock);
                    leader.set(false);
                    log.info("Released control-plane leader lock");
                } else {
                    leader.set(false);
                    sleepQuietly(RETRY_DELAY_MS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                log.warn("Leader election error, retrying in {}ms", RETRY_DELAY_MS, e);
                leader.set(false);
                sleepQuietly(RETRY_DELAY_MS);
            }
        }

        if (redLock.isHeldByCurrentThread()) {
            redLock.unlock();
        }
    }

    @SuppressWarnings("deprecation")
    private void holdUntilLost(RedissonRedLock redLock) throws InterruptedException {
        while (running && redLock.isHeldByCurrentThread()) {
            Thread.sleep(1_000);
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
