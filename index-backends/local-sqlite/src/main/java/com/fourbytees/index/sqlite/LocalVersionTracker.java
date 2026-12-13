package com.fourbytees.index.sqlite;

import com.fourbytees.common.error.StorageException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.UUID;

public final class LocalVersionTracker {
    private static final Logger log = LoggerFactory.getLogger(LocalVersionTracker.class);

    private final Path versionFile;
    private volatile long version;
    private volatile long appliedAtEpochMs;

    public LocalVersionTracker(String dbFilePath) {
        this.versionFile = Path.of(dbFilePath + ".version");
        loadInitial();
    }

    private void loadInitial() {
        if (!Files.exists(versionFile)) {
            this.version = 0L;
            this.appliedAtEpochMs = 0L;
            return;
        }
        try {
            String raw = Files.readString(versionFile, StandardCharsets.UTF_8).trim();
            if (raw.isEmpty()) {
                this.version = 0L;
                return;
            }
            String[] parts = raw.split("\\|");
            this.version = Math.max(0L, Long.parseLong(parts[0].trim()));
            this.appliedAtEpochMs = parts.length > 1 ? Long.parseLong(parts[1].trim()) : 0L;
        } catch (IOException | NumberFormatException e) {
            log.error("Failed to read local version file {}: {}", versionFile, e.getMessage());
            throw new StorageException("Failed to read local index version file " + versionFile, e);
        }
    }

    public long currentVersion() {
        return version;
    }

    public long appliedAtEpochMs() {
        return appliedAtEpochMs;
    }

    public String appliedAtIso() {
        return appliedAtEpochMs > 0 ? Instant.ofEpochMilli(appliedAtEpochMs).toString() : null;
    }

    public synchronized void markApplied(long newVersion) {
        if (newVersion < 0) {
            throw new IllegalArgumentException("Version must be >= 0, got: " + newVersion);
        }
        long nowMs = System.currentTimeMillis();
        Path parent = versionFile.getParent();
        try {
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Path tmp = versionFile.resolveSibling(
                    versionFile.getFileName().toString() + ".tmp-" + UUID.randomUUID());
            String content = newVersion + "|" + nowMs + "\n";
            Files.writeString(tmp, content, StandardCharsets.UTF_8);
            try {
                Files.move(tmp, versionFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException atomicNotSupported) {
                Files.move(tmp, versionFile, StandardCopyOption.REPLACE_EXISTING);
            }
            this.version = newVersion;
            this.appliedAtEpochMs = nowMs;
        } catch (IOException e) {
            throw new StorageException("Failed to persist local index version " + newVersion, e);
        }
    }
}
