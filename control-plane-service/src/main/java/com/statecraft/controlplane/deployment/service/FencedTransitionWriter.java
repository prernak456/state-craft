package com.statecraft.controlplane.deployment.service;

import com.statecraft.controlplane.deployment.domain.Deployment;
import com.statecraft.controlplane.deployment.domain.DeploymentState;
import com.statecraft.controlplane.deployment.domain.DeploymentTransition;
import com.statecraft.controlplane.deployment.repository.DeploymentRepository;
import com.statecraft.controlplane.deployment.repository.DeploymentTransitionRepository;
import com.statecraft.controlplane.deployment.statemachine.DeploymentStateMachine;
import java.time.Instant;
import java.util.UUID;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Applies one fenced deployment-state write as its own transactional unit. Separated out from
 * {@link DeploymentService} and {@link com.statecraft.controlplane.canary.evaluator.CanaryEvaluator}
 * specifically so {@code @Transactional} actually takes effect: {@code applyFencedTransition} is a
 * JPA {@code @Modifying} query, which requires an active transaction, and Spring's proxy-based AOP
 * only honors {@code @Transactional} on a call that goes through the bean's proxy — a method calling
 * another method on itself (self-invocation, the situation both those classes are in) bypasses the
 * proxy entirely. Putting the annotation here, on its own bean, makes every caller's call into it a
 * normal cross-bean call that the proxy does intercept.
 * <p>
 * Unlike {@link DeploymentService#startDeployment}, which throws a typed exception on conflict (a
 * human-facing REST call should see a 409), this returns {@code false} instead: a lock-free poller
 * discovering mid-write that another instance already moved the deployment on is an expected, benign
 * outcome of the design, not an error to surface.
 */
@Component
public class FencedTransitionWriter {

    private final DeploymentRepository deploymentRepository;
    private final DeploymentTransitionRepository transitionRepository;

    public FencedTransitionWriter(DeploymentRepository deploymentRepository, DeploymentTransitionRepository transitionRepository) {
        this.deploymentRepository = deploymentRepository;
        this.transitionRepository = transitionRepository;
    }

    /**
     * Re-reads the deployment fresh, confirms it's still in {@code expectedCurrentState} and the
     * transition is legal, and applies it with {@code fencingToken} — all in one transaction.
     *
     * @return {@code true} if the transition was applied; {@code false} if the deployment no longer
     *         exists, is no longer in {@code expectedCurrentState}, or {@code fencingToken} was stale
     */
    @Transactional
    public boolean applyFencedTransition(UUID deploymentId, DeploymentState expectedCurrentState, DeploymentState targetState, long fencingToken, String reason) {
        Deployment fresh = deploymentRepository.findById(deploymentId).orElse(null);
        if (fresh == null || fresh.getState() != expectedCurrentState) {
            return false;
        }
        if (!DeploymentStateMachine.isAllowed(fresh.getState(), targetState)) {
            return false;
        }
        int updated = deploymentRepository.applyFencedTransition(deploymentId, targetState, fencingToken, Instant.now());
        if (updated == 0) {
            return false;
        }
        transitionRepository.save(new DeploymentTransition(deploymentId, fresh.getState(), targetState, fencingToken, reason, Instant.now()));
        return true;
    }
}
