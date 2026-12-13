package com.fourbytees.index.hazelcast;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.partition.MigrationListener;
import com.hazelcast.partition.MigrationState;
import com.hazelcast.partition.PartitionLostEvent;
import com.hazelcast.partition.PartitionLostListener;
import com.hazelcast.partition.PartitionService;
import com.hazelcast.partition.ReplicaMigrationEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Registers Hazelcast {@link MigrationListener} and {@link PartitionLostListener} hooks to track
 * rebalance cycles, replica migrations, backup promotions, and critical partition loss events.
 */
final class HazelcastPartitionListener {
    private static final Logger log = LoggerFactory.getLogger(HazelcastPartitionListener.class);
    private static final int MAX_REBALANCE_HISTORY = 25;

    private final String nodeId;
    private final HazelcastInstance hazelcast;
    private final HazelcastIndexConfig config;
    private final LongSupplier rebuildEpochSupplier;

    private final AtomicBoolean rebalanceInProgress = new AtomicBoolean(false);
    private volatile long activeMigrationStartNano = 0L;
    private volatile Instant activeMigrationStartedAt = null;
    private final AtomicLong migrationCount = new AtomicLong();
    private final AtomicLong migratedReplicasCount = new AtomicLong();
    private final AtomicLong primaryMigrationsCount = new AtomicLong();
    private final AtomicLong failedMigrationsCount = new AtomicLong();
    private final AtomicLong lastRebalanceDurationMs = new AtomicLong(0L);
    private final AtomicLong totalRebalanceDurationMs = new AtomicLong(0L);
    private final AtomicLong backupPromotionsCount = new AtomicLong();
    private final AtomicLong partitionLostCount = new AtomicLong();
    private final AtomicLong criticalPartitionLostCount = new AtomicLong();
    private final AtomicLong lastCriticalLossRebuildEpoch = new AtomicLong(-1L);
    private final Deque<Map<String, Object>> rebalanceHistory = new ConcurrentLinkedDeque<>();

    private final UUID migrationListenerId;
    private final UUID partitionLostListenerId;

    HazelcastPartitionListener(String nodeId, HazelcastInstance hazelcast, HazelcastIndexConfig config,
                               LongSupplier rebuildEpochSupplier) {
        this.nodeId = nodeId;
        this.hazelcast = hazelcast;
        this.config = config;
        this.rebuildEpochSupplier = rebuildEpochSupplier;

        PartitionService ps = hazelcast.getPartitionService();
        this.migrationListenerId = ps.addMigrationListener(new IndexMigrationListener());
        this.partitionLostListenerId = ps.addPartitionLostListener(new IndexPartitionLostListener());
    }

    void clearCriticalLossOnRebuild() {
        criticalPartitionLostCount.set(0L);
        lastCriticalLossRebuildEpoch.set(-1L);
    }

    long migrationCount() { return migrationCount.get(); }
    long migratedReplicasCount() { return migratedReplicasCount.get(); }
    long lastRebalanceDurationMs() { return lastRebalanceDurationMs.get(); }
    long partitionLostCount() { return partitionLostCount.get(); }
    long backupPromotionsCount() { return backupPromotionsCount.get(); }

    long criticalPartitionLostCount() {
        long currentLost = criticalPartitionLostCount.get();
        if (currentLost == 0L) {
            return 0L;
        }
        long lossEpoch = lastCriticalLossRebuildEpoch.get();
        if (lossEpoch >= 0L) {
            long globalEpoch = safeRebuildEpoch();
            if (globalEpoch > lossEpoch) {
                criticalPartitionLostCount.set(0L);
                lastCriticalLossRebuildEpoch.set(-1L);
                log.info("HZ_CRITICAL_LOSS_CLEARED_BY_GLOBAL_REBUILD node={} lossEpoch={} currentRebuildEpoch={}",
                        nodeId, lossEpoch, globalEpoch);
                return 0L;
            }
        }
        return criticalPartitionLostCount.get();
    }

    private long safeRebuildEpoch() {
        if (rebuildEpochSupplier == null) {
            return 0L;
        }
        try {
            return rebuildEpochSupplier.getAsLong();
        } catch (RuntimeException e) {
            return -1L;
        }
    }

    Map<String, Object> rebalanceSnapshot() {
        Map<String, Object> rebalance = new LinkedHashMap<>();
        rebalance.put("rebalanceInProgress", rebalanceInProgress.get());
        rebalance.put("migrationCount", migrationCount.get());
        rebalance.put("migratedReplicasCount", migratedReplicasCount.get());
        rebalance.put("primaryMigrationsCount", primaryMigrationsCount.get());
        rebalance.put("failedMigrationsCount", failedMigrationsCount.get());
        rebalance.put("lastRebalanceDurationMs", lastRebalanceDurationMs.get());
        rebalance.put("totalRebalanceDurationMs", totalRebalanceDurationMs.get());
        rebalance.put("backupPromotionsCount", backupPromotionsCount.get());
        rebalance.put("partitionLostCount", partitionLostCount.get());
        rebalance.put("criticalPartitionLostCount", criticalPartitionLostCount());
        rebalance.put("history", new ArrayList<>(rebalanceHistory));
        return rebalance;
    }

    void handlePartitionLost(int partitionId, int lostBackupCount, boolean allReplicasLost, Object source) {
        boolean dataLost = allReplicasLost || lostBackupCount >= config.backupCount();
        if (!dataLost) {
            long promoted = backupPromotionsCount.incrementAndGet();
            log.info("HZ_BACKUP_PROMOTED node={} partitionId={} lostReplicaIndex={} configuredBackups={} totalPromoted={}",
                    nodeId, partitionId, lostBackupCount, config.backupCount(), promoted);
            return;
        }
        long totalLost = partitionLostCount.incrementAndGet();
        long epochAtLoss = Math.max(0L, safeRebuildEpoch());
        lastCriticalLossRebuildEpoch.accumulateAndGet(epochAtLoss, Math::max);
        criticalPartitionLostCount.incrementAndGet();
        log.error("HZ_PARTITION_LOST node={} partitionId={} lostBackupCount={} configuredBackups={} allReplicasLost={} source={} totalLost={} rebuildEpoch={}",
                nodeId, partitionId, lostBackupCount, config.backupCount(), allReplicasLost, source, totalLost, epochAtLoss);
    }

    void close() {
        if (!hazelcast.getLifecycleService().isRunning()) {
            return;
        }
        try {
            PartitionService ps = hazelcast.getPartitionService();
            if (migrationListenerId != null) {
                ps.removeMigrationListener(migrationListenerId);
            }
            if (partitionLostListenerId != null) {
                ps.removePartitionLostListener(partitionLostListenerId);
            }
        } catch (RuntimeException ignored) {
        }
    }

    private final class IndexMigrationListener implements MigrationListener {
        @Override
        public void migrationStarted(MigrationState state) {
            rebalanceInProgress.set(true);
            activeMigrationStartNano = System.nanoTime();
            activeMigrationStartedAt = Instant.now();
            log.info("HZ_REBALANCE_STARTED node={} plannedMigrations={} startEpochMs={}",
                    nodeId, state.getPlannedMigrations(), state.getStartTime());
        }

        @Override
        public void migrationFinished(MigrationState state) {
            long startNano = activeMigrationStartNano;
            long wallMs = startNano > 0 ? Math.max(0L, (System.nanoTime() - startNano) / 1_000_000L) : 0L;
            long durationMs = Math.max(state.getTotalElapsedTime(), wallMs);
            Instant startedAt = activeMigrationStartedAt;
            Instant finishedAt = Instant.now();

            rebalanceInProgress.set(false);
            long cycle = migrationCount.incrementAndGet();
            lastRebalanceDurationMs.set(durationMs);
            totalRebalanceDurationMs.addAndGet(durationMs);

            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("cycle", cycle);
            entry.put("startedAt", startedAt != null ? startedAt.toString() : Instant.ofEpochMilli(state.getStartTime()).toString());
            entry.put("finishedAt", finishedAt.toString());
            entry.put("plannedMigrations", state.getPlannedMigrations());
            entry.put("completedMigrations", state.getCompletedMigrations());
            entry.put("remainingMigrations", state.getRemainingMigrations());
            entry.put("durationMs", durationMs);
            rebalanceHistory.addLast(entry);
            while (rebalanceHistory.size() > MAX_REBALANCE_HISTORY) {
                rebalanceHistory.pollFirst();
            }

            log.info("HZ_REBALANCE_FINISHED node={} cycle={} completed={}/{} durationMs={} partitionLostCount={}",
                    nodeId, cycle, state.getCompletedMigrations(), state.getPlannedMigrations(),
                    durationMs, partitionLostCount.get());
        }

        @Override
        public void replicaMigrationCompleted(ReplicaMigrationEvent event) {
            migratedReplicasCount.incrementAndGet();
            if (event.getReplicaIndex() == 0) {
                primaryMigrationsCount.incrementAndGet();
            }
        }

        @Override
        public void replicaMigrationFailed(ReplicaMigrationEvent event) {
            long failed = failedMigrationsCount.incrementAndGet();
            log.warn("HZ_REPLICA_MIGRATION_FAILED node={} partitionId={} replicaIndex={} source={} dest={} totalFailed={}",
                    nodeId, event.getPartitionId(), event.getReplicaIndex(),
                    event.getSource(), event.getDestination(), failed);
        }
    }

    private final class IndexPartitionLostListener implements PartitionLostListener {
        @Override
        public void partitionLost(PartitionLostEvent event) {
            handlePartitionLost(event.getPartitionId(), event.getLostBackupCount(),
                    event.allReplicasInPartitionLost(), event.getEventSource());
        }
    }
}
