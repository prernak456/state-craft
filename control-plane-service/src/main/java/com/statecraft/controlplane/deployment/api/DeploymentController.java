package com.statecraft.controlplane.deployment.api;

import com.statecraft.controlplane.deployment.domain.Deployment;
import com.statecraft.controlplane.deployment.domain.DeploymentState;
import com.statecraft.controlplane.deployment.domain.DeploymentTransition;
import com.statecraft.controlplane.deployment.service.DeploymentService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class DeploymentController {

    private final DeploymentService deploymentService;

    public DeploymentController(DeploymentService deploymentService) {
        this.deploymentService = deploymentService;
    }

    @PostMapping("/deployments")
    @ResponseStatus(HttpStatus.CREATED)
    public DeploymentResponse start(@Valid @RequestBody StartDeploymentRequest request) {
        Deployment deployment = deploymentService.startDeployment(
                request.serviceId(), request.p99ThresholdMs(), request.errorRateThreshold());
        return DeploymentResponse.from(deployment, deploymentService.getTransitionHistory(deployment.getId()));
    }

    @GetMapping("/deployments/{id}")
    public DeploymentResponse status(@PathVariable UUID id) {
        Deployment deployment = deploymentService.getDeployment(id);
        return DeploymentResponse.from(deployment, deploymentService.getTransitionHistory(id));
    }

    @PostMapping("/deployments/{id}/abort")
    public DeploymentResponse abort(@PathVariable UUID id) {
        Deployment deployment = deploymentService.abort(id);
        return DeploymentResponse.from(deployment, deploymentService.getTransitionHistory(id));
    }

    /**
     * {@code p99ThresholdMs} and {@code errorRateThreshold} are optional: omitted or {@code null}
     * means "use the configured default" (today's global {@code statecraft.canary.*} values),
     * exactly as if this deployment had never set its own.
     */
    public record StartDeploymentRequest(@NotBlank String serviceId, Double p99ThresholdMs, Double errorRateThreshold) {
    }

    public record DeploymentResponse(
            UUID id,
            String serviceId,
            DeploymentState state,
            long lastFencingToken,
            Instant createdAt,
            Instant updatedAt,
            double p99ThresholdMs,
            double errorRateThreshold,
            List<TransitionResponse> history) {

        static DeploymentResponse from(Deployment deployment, List<DeploymentTransition> history) {
            return new DeploymentResponse(
                    deployment.getId(),
                    deployment.getServiceId(),
                    deployment.getState(),
                    deployment.getLastFencingToken(),
                    deployment.getCreatedAt(),
                    deployment.getUpdatedAt(),
                    deployment.getP99ThresholdMs(),
                    deployment.getErrorRateThreshold(),
                    history.stream().map(TransitionResponse::from).toList());
        }
    }

    public record TransitionResponse(
            DeploymentState fromState, DeploymentState toState, long fencingToken, String reason, Instant occurredAt) {

        static TransitionResponse from(DeploymentTransition transition) {
            return new TransitionResponse(
                    transition.getFromState(),
                    transition.getToState(),
                    transition.getFencingToken(),
                    transition.getReason(),
                    transition.getOccurredAt());
        }
    }
}
