package com.fourbytees.index.sqlite;

import com.fourbytees.common.config.Env;
import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.KeyValueStore;
import com.fourbytees.common.spi.SnapshotSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Design A ({@code local-sqlite}) implementation of {@link SnapshotSupport}.
 * Encapsulates snapshot publication, cluster metadata announcements, download resolution,
 * and freshness-tracked background synchronization so {@code WorkerApp} stays backend-agnostic.
 */
public final class SqliteSnapshotBootstrapper implements SnapshotSupport {
    private static final Logger log = LoggerFactory.getLogger(SqliteSnapshotBootstrapper.class);
    private static final int RETAINED_SNAPSHOTS = 5;

    private final String dbPath;
    private final SnapshotStore snapshotStore;
    private final SnapshotSyncService syncService;
    private final SqliteSearchBackend reader;
    private final KeyValueStore<String, String> indexMeta;
    private final long publishIntervalMs;

    public SqliteSnapshotBootstrapper(String dbPath, SnapshotStore snapshotStore, SnapshotSyncService syncService,
                                      SqliteSearchBackend reader, Coordination coordination) {
        this(dbPath, snapshotStore, syncService, reader,
                coordination.map(SystemConstants.MAP_INDEX_META), Env.getLong("PUBLISH_INTERVAL_MS", 0L));
    }

    SqliteSnapshotBootstrapper(String dbPath, SnapshotStore snapshotStore, SnapshotSyncService syncService,
                               SqliteSearchBackend reader, KeyValueStore<String, String> indexMeta,
                               long publishIntervalMs) {
        this.dbPath = dbPath;
        this.snapshotStore = snapshotStore;
        this.syncService = syncService;
        this.reader = reader;
        this.indexMeta = indexMeta;
        this.publishIntervalMs = publishIntervalMs;
        this.syncService.setResolver(this::resolveAnnouncement);
    }

    @Override
    public String sourcePath() {
        return dbPath;
    }

    @Override
    public void publishSnapshot(long version, String sourcePath, long publishedAtMs, String publicBaseUrl) {
        snapshotStore.publishSnapshot(version, sourcePath);
        snapshotStore.retainLatest(RETAINED_SNAPSHOTS);
        String sha = snapshotStore.sha256Of(version).orElse("");
        indexMeta.put(SystemConstants.SNAPSHOT_ANNOUNCE_PREFIX + version,
                publicBaseUrl + "/internal/snapshot/" + version + "|" + sha + "|" + snapshotStore.size(version));
        indexMeta.put(SystemConstants.SNAPSHOT_PUBLISHED_AT_PREFIX + version, String.valueOf(publishedAtMs));
        indexMeta.put(SystemConstants.INDEX_SNAPSHOT_VERSION_KEY, String.valueOf(version));
        reader.markServedVersion(version);
    }

    @Override
    public Optional<Path> findSnapshot(long version) {
        return snapshotStore.findSnapshot(version);
    }

    @Override
    public long publishedSnapshotVersion() {
        try {
            String raw = indexMeta.get(SystemConstants.INDEX_SNAPSHOT_VERSION_KEY);
            if (raw == null || raw.isBlank()) {
                return 0L;
            }
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            return 0L;
        } catch (RuntimeException e) {
            throw new StorageException("Failed to read published snapshot version from coordination", e);
        }
    }

    @Override
    public Runnable createSyncTask(String nodeId, AtomicLong lastFreshnessMs) {
        return () -> {
            long target = publishedSnapshotVersion();
            long served = reader.servedVersion();
            if (target > served && syncService.syncToVersion(target)) {
                long appliedAt = reader.lastAppliedAtEpochMs();
                String rawPublishedAt = indexMeta.get(SystemConstants.SNAPSHOT_PUBLISHED_AT_PREFIX + target);
                if (rawPublishedAt != null && appliedAt > 0) {
                    try {
                        long freshness = Math.max(0L, appliedAt - Long.parseLong(rawPublishedAt));
                        if (lastFreshnessMs != null) {
                            lastFreshnessMs.set(freshness);
                        }
                        log.info("FRESHNESS version={} node={} ms={}", target, nodeId, freshness);
                    } catch (NumberFormatException ignored) {
                    }
                }
            }
        };
    }

    @Override
    public long autoPublishIntervalMs() {
        return publishIntervalMs;
    }

    private SnapshotSyncService.Announcement resolveAnnouncement(long version) {
        String raw = indexMeta.get(SystemConstants.SNAPSHOT_ANNOUNCE_PREFIX + version);
        if (raw == null) {
            return null;
        }
        String[] parts = raw.split("\\|", -1);
        try {
            return new SnapshotSyncService.Announcement(
                    parts[0],
                    parts.length > 1 && !parts[1].isBlank() ? parts[1] : null,
                    parts.length > 2 ? Long.parseLong(parts[2]) : -1L);
        } catch (RuntimeException e) {
            return null;
        }
    }
}
