package com.statecraft.controlplane.canary.weight;

import org.springframework.data.jpa.repository.JpaRepository;

public interface WeightHistoryRepository extends JpaRepository<WeightHistory, Long> {

    boolean existsByTriggeredAtVersion(long triggeredAtVersion);
}
