package com.statecraft.controlplane.deployment;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface DeploymentTransitionRepository extends JpaRepository<DeploymentTransition, Long> {

    List<DeploymentTransition> findByDeploymentIdOrderByOccurredAtAsc(UUID deploymentId);
}
