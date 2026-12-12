package com.fourbytees.worker.http;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fourbytees.common.http.ApiErrors;
import com.fourbytees.common.spi.SnapshotSupport;

import io.javalin.Javalin;
import io.javalin.http.Context;

/**
 * Snapshot download endpoint ({@code GET /internal/snapshot/{version}}) backed by the SPI {@link SnapshotSupport}.
 */
final class SnapshotRoutes {
    private static final Logger log = LoggerFactory.getLogger(SnapshotRoutes.class);

    private final SnapshotSupport snapshotSupport;
    private final WorkerHttpSupport http;

    SnapshotRoutes(SnapshotSupport snapshotSupport, WorkerHttpSupport http) {
        this.snapshotSupport = snapshotSupport;
        this.http = http;
    }

    void register(Javalin app) {
        app.get("/internal/snapshot/{version}", this::downloadSnapshot);
    }

    private void downloadSnapshot(Context ctx) {
        if (snapshotSupport == null) {
            http.json(ctx, 404, ApiErrors.notFound("Snapshots not supported by active index backend"));
            return;
        }
        long version;
        try {
            version = Long.parseLong(ctx.pathParam("version"));
        } catch (NumberFormatException e) {
            http.json(ctx, 400, ApiErrors.badRequest("Invalid snapshot version"));
            return;
        }
        if (version < 0) {
            http.json(ctx, 400, ApiErrors.badRequest("Snapshot version must be non-negative"));
            return;
        }
        Optional<Path> snap = snapshotSupport.findSnapshot(version);
        if (snap.isEmpty()) {
            http.json(ctx, 404, ApiErrors.notFound("Snapshot not found for version " + version));
            return;
        }
        Path file = snap.get();
        try {
            if (!Files.isRegularFile(file)) {
                throw new IOException("Snapshot path is not a regular file");
            }
            long size = Files.size(file);
            var stream = Files.newInputStream(file); // Javalin closes the stream after sending it
            ctx.status(200)
                    .contentType("application/octet-stream")
                    .header("Content-Length", String.valueOf(size))
                    .header("Content-Disposition", "attachment; filename=\"" + file.getFileName() + "\"")
                    .result(stream);
        } catch (IOException e) {
            log.error("Failed to stream snapshot v{} from {}", version, file, e);
            http.json(ctx, 500, ApiErrors.internalServerError());
        }
    }
}
