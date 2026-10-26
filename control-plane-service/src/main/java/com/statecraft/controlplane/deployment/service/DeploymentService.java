package com.statecraft.controlplane.deployment.service;

import com.statecraft.controlplane.deployment.domain.Deployment;
import com.statecraft.controlplane.deployment.domain.DeploymentState;
import com.statecraft.controlplane.deployment.domain.DeploymentTransition;
import com.statecraft.controlplane.deployment.exception.ActiveDeploymentExistsException;
import com.statecraft.controlplane.deployment.exception.DeploymentNotFoundException;
import com.statecraft.controlplane.deployment.exception.StaleFencingTokenException;
import com.statecraft.controlplane.deployment.lock.DeploymentLeaderElector;
import com.statecraft.controlplane.deployment.repository.DeploymentRepository;
import com.statecraft.controlplane.deployment.repository.DeploymentTransitionRepository;
import com.statecraft.controlplane.deployment.statemachine.DeploymentStateMachine;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Application service for the deployment state machine. Every transition (including the initial
 * INIT -&gt; EXPANDING kicked off by {@link #startDeployment}) goes through
 * {@link #applyTransition}, which is the only place that acquires the per-deployment leader lock,
 * validates the transition, and performs the fenced write.
 */
@Service
public class DeploymentService {

    private static final Logger log = LoggerFactory.getLogger(DeploymentService.class);
    private static final Duration LOCK_WAIT = Duration.ofSeconds(5);
    private static final Duration LOCK_LEASE = Duration.ofSeconds(10);

    private final DeploymentRepository deploymentRepository;
    private final DeploymentTransitionRepository transitionRepository;
    private final DeploymentLeaderElector leaderElector;
    private final double defaultP99ThresholdMs;
    private final double defaultErrorRateThreshold;

    public DeploymentService(
            DeploymentRepository deploymentRepository,
            DeploymentTransitionRepository transitionRepository,
            DeploymentLeaderElector leaderElector,
            @Value("${statecraft.canary.p99-threshold-ms:500}") double defaultP99ThresholdMs,
            @Value("${statecraft.canary.error-rate-threshold:0.05}") double defaultErrorRateThreshold) {
        this.deploymentRepository = deploymentRepository;
        this.transitionRepository = transitionRepository;
        this.leaderElector = leaderElector;
        this.defaultP99ThresholdMs = defaultP99ThresholdMs;
        this.defaultErrorRateThreshold = defaultErrorRateThreshold;
    }

    /**
     * Starts a deployment with the default SLO thresholds (today's global {@code statecraft.canary.*}
     * values). {@code @Transactional} here too, not just on the overload below: Spring's proxy-based
     * AOP only applies a method's own transactional boundary to calls that go through the proxy, and
     * this method calling the other overload is a same-instance (self-invocation) call that bypasses
     * it — so without this annotation here, a caller hitting this overload would get no transaction
     * at all.
     */
    @Transactional
    public Deployment startDeployment(String serviceId) {
        return startDeployment(serviceId, null, null);
    }

    /**
     * Creates the deployment row and immediately advances it INIT -&gt; EXPANDING. Concurrent starts
     * for the same service are rejected by the database's partial unique index
     * (one active deployment per service), not by application-level locking — the per-deployment
     * lock only exists once a deployment id is already known.
     *
     * @param p99ThresholdMs     this deployment's own P99 breach threshold, or {@code null} to use
     *                           the configured default
     * @param errorRateThreshold this deployment's own 5xx-rate breach threshold, or {@code null} to
     *                           use the configured default
     */
    @Transactional
    public Deployment startDeployment(String serviceId, Double p99ThresholdMs, Double errorRateThreshold) {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        Deployment deployment = new Deployment(id, serviceId, DeploymentState.INIT, now,
                p99ThresholdMs != null ? p99ThresholdMs : defaultP99ThresholdMs,
                errorRateThreshold != null ? errorRateThreshold : defaultErrorRateThreshold);

        try {
            deploymentRepository.saveAndFlush(deployment);
        } catch (DataIntegrityViolationException e) {
            throw new ActiveDeploymentExistsException(serviceId);
        }
        transitionRepository.save(new DeploymentTransition(id, null, DeploymentState.INIT, 0, "created", now));
        log.info("Started deployment {} for service '{}' (p99-threshold-ms={}, error-rate-threshold={})",
                id, serviceId, deployment.getP99ThresholdMs(), deployment.getErrorRateThreshold());

        return applyTransition(id, DeploymentState.EXPANDING, "start");
    }

    @Transactional
    public Deployment abort(UUID deploymentId) {
        return applyTransition(deploymentId, DeploymentState.ROLLING_BACK, "manual-abort");
    }

    @Transactional(readOnly = true)
    public Deployment getDeployment(UUID deploymentId) {
        return deploymentRepository.findById(deploymentId)
                .orElseThrow(() -> new DeploymentNotFoundException(deploymentId));
    }

    @Transactional(readOnly = true)
    public List<DeploymentTransition> getTransitionHistory(UUID deploymentId) {
        return transitionRepository.findByDeploymentIdOrderByOccurredAtAsc(deploymentId);
    }

    /**
     * Acquires the per-deployment lock, validates the transition against the state machine, applies
     * it with the fencing token the lock granted, and records it in the transition history — all
     * under one lock hold and one DB transaction.
     *
     * @throws DeploymentNotFoundException      if the deployment doesn't exist
     * @throws IllegalStateTransitionException  if {@code target} isn't reachable from the current state
     * @throws StaleFencingTokenException       if a newer leader already advanced this deployment
     * @throws DeploymentLockUnavailableException if the per-deployment lock couldn't be acquired in time
     */
    private Deployment applyTransition(UUID deploymentId, DeploymentState target, String reason) {
        try (DeploymentLeaderElector.FencedLease lease = leaderElector.acquire(deploymentId.toString(), LOCK_WAIT, LOCK_LEASE)) {
            Deployment deployment = deploymentRepository.findById(deploymentId)
                    .orElseThrow(() -> new DeploymentNotFoundException(deploymentId));
            DeploymentState currentState = deployment.getState();

            DeploymentStateMachine.validateTransition(currentState, target);

            int updated = deploymentRepository.applyFencedTransition(deploymentId, target, lease.fencingToken(), Instant.now());
            if (updated == 0) {
                throw new StaleFencingTokenException(deploymentId, lease.fencingToken());
            }

            transitionRepository.save(new DeploymentTransition(
                    deploymentId, currentState, target, lease.fencingToken(), reason, Instant.now()));
            log.info("Deployment {} transitioned {} -> {} (token={}, reason={})",
                    deploymentId, currentState, target, lease.fencingToken(), reason);

            return deploymentRepository.findById(deploymentId)
                    .orElseThrow(() -> new DeploymentNotFoundException(deploymentId));
        }
    }
}
