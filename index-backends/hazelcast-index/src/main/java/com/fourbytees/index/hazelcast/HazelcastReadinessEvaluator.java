package com.fourbytees.index.hazelcast;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.partition.Partition;
import com.hazelcast.partition.PartitionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Evaluates partition-aware readiness for Design B: member lifecycle, cluster size,
 * partition assignment completeness, local/cluster safety, and unrecovered critical partition loss.
 */
final class HazelcastReadinessEvaluator {
    private static final Logger log = LoggerFactory.getLogger(HazelcastReadinessEvaluator.class);

    private final HazelcastInstance hazelcast;
    private final HazelcastIndexConfig config;
    private final HazelcastPartitionListener partitionListener;

    HazelcastReadinessEvaluator(HazelcastInstance hazelcast, HazelcastIndexConfig config,
                                HazelcastPartitionListener partitionListener) {
        this.hazelcast = hazelcast;
        this.config = config;
        this.partitionListener = partitionListener;
    }

    HazelcastIndexDiagnostics.ReadinessReport evaluate() {
        List<String> reasons = new ArrayList<>();
        boolean running;
        try {
            running = hazelcast != null && hazelcast.getLifecycleService().isRunning();
        } catch (RuntimeException e) {
            running = false;
        }
        if (!running) {
            reasons.add("Hazelcast instance is not running");
            return new HazelcastIndexDiagnostics.ReadinessReport(false, false, false, false, false,
                    0, config.minClusterMembers(), 0, 0, 0,
                    partitionListener.partitionLostCount(), partitionListener.criticalPartitionLostCount(), reasons);
        }

        try {
            int clusterSize = hazelcast.getCluster().getMembers().size();
            if (clusterSize < config.minClusterMembers()) {
                reasons.add("cluster size " + clusterSize + " is below minClusterMembers " + config.minClusterMembers());
            }

            PartitionService ps = hazelcast.getPartitionService();
            Set<Partition> partitions = ps.getPartitions();
            int total = partitions.size();
            int local = 0;
            int unassigned = 0;
            for (Partition p : partitions) {
                Member owner = p.getOwner();
                if (owner == null) {
                    unassigned++;
                } else if (owner.localMember()) {
                    local++;
                }
            }
            boolean tableInit = total > 0 && unassigned == 0;
            if (!tableInit) {
                reasons.add("partition table not fully assigned (total=" + total + ", unassigned=" + unassigned + ")");
            }

            boolean localSafe;
            try {
                localSafe = ps.isLocalMemberSafe();
            } catch (RuntimeException e) {
                localSafe = false;
            }
            if (!localSafe) {
                reasons.add("local Hazelcast member is not yet partition-safe (rebalance in flight)");
            }

            boolean clusterSafe;
            try {
                clusterSafe = ps.isClusterSafe();
            } catch (RuntimeException e) {
                clusterSafe = false;
            }
            if (config.requireClusterSafe() && !clusterSafe) {
                reasons.add("Hazelcast cluster is not yet partition-safe (rebalance in flight)");
            }

            long criticalLost = partitionListener.criticalPartitionLostCount();
            if (config.failReadyOnPartitionLoss() && criticalLost > 0) {
                reasons.add("critical partition loss detected (" + criticalLost + " unrecovered events)");
            }

            boolean ready = reasons.isEmpty();
            return new HazelcastIndexDiagnostics.ReadinessReport(
                    ready, true, tableInit, localSafe, clusterSafe,
                    clusterSize, config.minClusterMembers(), local, total, unassigned,
                    partitionListener.partitionLostCount(), criticalLost, reasons
            );
        } catch (RuntimeException e) {
            log.warn("Partition readiness evaluation failed: {}", e.toString());
            reasons.add("partition readiness check failed");
            return new HazelcastIndexDiagnostics.ReadinessReport(false, false, false, false, false,
                    0, config.minClusterMembers(), 0, 0, 0,
                    partitionListener.partitionLostCount(), partitionListener.criticalPartitionLostCount(), reasons);
        }
    }
}
