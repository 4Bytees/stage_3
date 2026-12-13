package com.fourbytees.index.hazelcast;

import com.fourbytees.common.error.StorageException;
import com.hazelcast.config.InvalidConfigurationException;
import com.hazelcast.config.MapConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.partition.Partition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Set;

/**
 * Manages the distributed Hazelcast {@link IMap} structures for Design B, including synchronous backup
 * configuration ({@code backup-count >= 1}, zero CP dependency) and generation-swapped clean rebuilds.
 */
public final class HazelcastIndexStore {
    private static final Logger log = LoggerFactory.getLogger(HazelcastIndexStore.class);

    public static final String KEY_ACTIVE_GEN = "active-gen";
    public static final String KEY_GEN_SEQ = "gen-seq";
    public static final String KEY_REBUILD_EPOCH = "rebuild-epoch";

    private final HazelcastInstance hazelcast;
    private final HazelcastIndexConfig config;
    private final IMap<String, Long> controlMap;

    public HazelcastIndexStore(HazelcastInstance hazelcast, HazelcastIndexConfig config) {
        this.hazelcast = hazelcast;
        this.config = config;
        configureWildcardMaps();
        this.controlMap = hazelcast.getMap(controlMapName());
        this.controlMap.putIfAbsent(KEY_ACTIVE_GEN, 0L);
        this.controlMap.putIfAbsent(KEY_GEN_SEQ, 0L);
        this.controlMap.putIfAbsent(KEY_REBUILD_EPOCH, 0L);
        long gen = activeGeneration();
        postingsMap(gen).getLocalMapStats();
        booksMap(gen).getLocalMapStats();
    }

    private void configureWildcardMaps() {
        String pattern = config.mapPrefix() + "-*";
        MapConfig mapConfig = new MapConfig(pattern)
                .setBackupCount(config.backupCount())
                .setAsyncBackupCount(0)
                .setStatisticsEnabled(true);
        try {
            MapConfig existing = hazelcast.getConfig().getMapConfigs().get(pattern);
            if (existing == null) {
                hazelcast.getConfig().addMapConfig(mapConfig);
                log.info("Registered dynamic Hazelcast MapConfig '{}' with sync backupCount={}",
                        pattern, config.backupCount());
            }
        } catch (InvalidConfigurationException e) {
            log.debug("Dynamic MapConfig '{}' already present on cluster: {}", pattern, e.getMessage());
        }
    }

    public HazelcastInstance hazelcast() {
        return hazelcast;
    }

    public HazelcastIndexConfig config() {
        return config;
    }

    public String controlMapName() {
        return config.mapPrefix() + "-control";
    }

    public long activeGeneration() {
        Long gen = controlMap.get(KEY_ACTIVE_GEN);
        return gen == null ? 0L : gen;
    }

    public long allocateNextGeneration() {
        while (true) {
            Long current = controlMap.get(KEY_GEN_SEQ);
            if (current == null) {
                if (controlMap.putIfAbsent(KEY_GEN_SEQ, 1L) == null) {
                    return 1L;
                }
            } else {
                long next = Math.max(current + 1L, activeGeneration() + 1L);
                if (controlMap.replace(KEY_GEN_SEQ, current, next)) {
                    return next;
                }
            }
        }
    }

    public long switchActiveGeneration(long newGeneration) {
        Long previous = controlMap.put(KEY_ACTIVE_GEN, newGeneration);
        return previous == null ? 0L : previous;
    }

    public long rebuildEpoch() {
        Long epoch = controlMap.get(KEY_REBUILD_EPOCH);
        return epoch == null ? 0L : epoch;
    }

    public long incrementRebuildEpoch() {
        while (true) {
            Long current = controlMap.get(KEY_REBUILD_EPOCH);
            if (current == null) {
                if (controlMap.putIfAbsent(KEY_REBUILD_EPOCH, 1L) == null) {
                    return 1L;
                }
            } else {
                long next = current + 1L;
                if (controlMap.replace(KEY_REBUILD_EPOCH, current, next)) {
                    return next;
                }
            }
        }
    }

    public void destroyGeneration(long generation) {
        if (generation < 0) {
            return;
        }
        try {
            postingsMap(generation).destroy();
            booksMap(generation).destroy();
            bookTermsMap(generation).destroy();
            languagesMap(generation).destroy();
            yearsMap(generation).destroy();
        } catch (RuntimeException e) {
            log.warn("Best-effort cleanup of index generation {} encountered: {}", generation, e.toString());
        }
    }

    public void clearGeneration(long generation) {
        postingsMap(generation).clear();
        booksMap(generation).clear();
        bookTermsMap(generation).clear();
        languagesMap(generation).clear();
        yearsMap(generation).clear();
    }

    public IMap<String, TermPostings> postingsMap(long generation) {
        return hazelcast.getMap(config.mapPrefix() + "-g" + generation + "-postings");
    }

    public IMap<Integer, StoredBook> booksMap(long generation) {
        return hazelcast.getMap(config.mapPrefix() + "-g" + generation + "-books");
    }

    public IMap<Integer, Set<String>> bookTermsMap(long generation) {
        return hazelcast.getMap(config.mapPrefix() + "-g" + generation + "-book-terms");
    }

    public IMap<String, Integer> languagesMap(long generation) {
        return hazelcast.getMap(config.mapPrefix() + "-g" + generation + "-languages");
    }

    public IMap<Integer, Integer> yearsMap(long generation) {
        return hazelcast.getMap(config.mapPrefix() + "-g" + generation + "-years");
    }

    private void requireRunning() {
        if (!hazelcast.getLifecycleService().isRunning()) {
            throw new StorageException("Hazelcast index store is not running");
        }
    }

    public int booksCount() {
        requireRunning();
        try {
            return booksMap(activeGeneration()).size();
        } catch (RuntimeException e) {
            throw new StorageException("Failed to read indexed books count from Hazelcast", e);
        }
    }

    public int termsCount() {
        requireRunning();
        try {
            return postingsMap(activeGeneration()).size();
        } catch (RuntimeException e) {
            throw new StorageException("Failed to read indexed terms count from Hazelcast", e);
        }
    }

    public long localOwnedMemoryBytes() {
        requireRunning();
        try {
            long gen = activeGeneration();
            return postingsMap(gen).getLocalMapStats().getOwnedEntryMemoryCost()
                    + booksMap(gen).getLocalMapStats().getOwnedEntryMemoryCost()
                    + bookTermsMap(gen).getLocalMapStats().getOwnedEntryMemoryCost()
                    + languagesMap(gen).getLocalMapStats().getOwnedEntryMemoryCost()
                    + yearsMap(gen).getLocalMapStats().getOwnedEntryMemoryCost();
        } catch (RuntimeException e) {
            throw new StorageException("Failed to read local owned memory stats from Hazelcast", e);
        }
    }

    public long localBackupMemoryBytes() {
        requireRunning();
        try {
            long gen = activeGeneration();
            return postingsMap(gen).getLocalMapStats().getBackupEntryMemoryCost()
                    + booksMap(gen).getLocalMapStats().getBackupEntryMemoryCost()
                    + bookTermsMap(gen).getLocalMapStats().getBackupEntryMemoryCost()
                    + languagesMap(gen).getLocalMapStats().getBackupEntryMemoryCost()
                    + yearsMap(gen).getLocalMapStats().getBackupEntryMemoryCost();
        } catch (RuntimeException e) {
            throw new StorageException("Failed to read local backup memory stats from Hazelcast", e);
        }
    }

    public double sizeMb() {
        requireRunning();
        try {
            long localOwned = localOwnedMemoryBytes();
            Set<Partition> partitions = hazelcast.getPartitionService().getPartitions();
            int totalPartitions = partitions.size();
            int localPartitions = 0;
            for (Partition p : partitions) {
                if (p.getOwner() != null && p.getOwner().localMember()) {
                    localPartitions++;
                }
            }
            if (localOwned > 0 && localPartitions > 0 && totalPartitions > 0) {
                double clusterPrimaryBytes = localOwned * ((double) totalPartitions / localPartitions);
                return clusterPrimaryBytes / (1024.0 * 1024.0);
            }
            return localOwned / (1024.0 * 1024.0);
        } catch (StorageException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new StorageException("Failed to estimate Hazelcast index size", e);
        }
    }
}
