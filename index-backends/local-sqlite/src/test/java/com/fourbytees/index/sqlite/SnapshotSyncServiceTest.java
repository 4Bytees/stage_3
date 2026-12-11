package com.fourbytees.index.sqlite;

import com.fourbytees.common.model.BookMetadata;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SnapshotSyncServiceTest {
    @TempDir
    Path tempDir;

    @Test
    void cancelsHangingSnapshotBodyAtDeadlineWithoutHanging() throws Exception {
        Path localDb = tempDir.resolve("local-timeout.db");
        SqliteStore store = new SqliteStore(localDb.toString());
        SqliteSearchBackend reader = new SqliteSearchBackend(localDb.toString(), 1);

        CountDownLatch releaseServer = new CountDownLatch(1);
        try (ServerSocket serverSocket = new ServerSocket(0)) {
            int port = serverSocket.getLocalPort();
            Thread serverThread = new Thread(() -> {
                try (Socket client = serverSocket.accept()) {
                    OutputStream out = client.getOutputStream();
                    String headers = "HTTP/1.1 200 OK\r\n"
                            + "Content-Type: application/octet-stream\r\n"
                            + "Content-Length: 65536\r\n\r\n";
                    out.write(headers.getBytes(StandardCharsets.US_ASCII));
                    out.write(new byte[] {1, 2, 3, 4, 5, 6, 7, 8});
                    out.flush();
                    releaseServer.await(5, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                }
            }, "hanging-snapshot-server");
            serverThread.setDaemon(true);
            serverThread.start();

            SnapshotSyncService sync = new SnapshotSyncService(
                    store,
                    reader,
                    "",
                    v -> new SnapshotSyncService.Announcement(
                            "http://127.0.0.1:" + port + "/internal/snapshot/" + v, null, -1L),
                    Duration.ofMillis(250));

            long startedAt = System.nanoTime();
            boolean applied = sync.syncToVersion(1L);
            long elapsedMs = (System.nanoTime() - startedAt) / 1_000_000L;

            assertFalse(applied, "hanging snapshot download must fail at deadline");
            assertEquals(0L, reader.servedVersion());
            assertTrue(elapsedMs < 2_000L, "sync should abort near 250ms deadline, took " + elapsedMs + "ms");
        } finally {
            releaseServer.countDown();
            reader.close();
        }
    }

    @Test
    void downloadsVerifiesSha256AndAppliesValidSnapshotAndRejectsCorruptChecksum() throws Exception {
        Path sourceDb = tempDir.resolve("source.db");
        SqliteStore sourceStore = new SqliteStore(sourceDb.toString());
        sourceStore.saveBookIndex(new BookMetadata(7, "Synced Book", "Author X", "en", 1999),
                Map.of("voyage", List.of(1, 5)));

        SnapshotStore snapshotStore = new SnapshotStore(tempDir.resolve("snapshots").toString());
        Path snapshotFile = snapshotStore.publishSnapshot(2L, sourceDb.toString());
        byte[] snapshotBytes = Files.readAllBytes(snapshotFile);
        String validSha = SnapshotStore.sha256(snapshotFile);

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/snapshot/2", exchange -> {
            exchange.sendResponseHeaders(200, snapshotBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(snapshotBytes);
            } catch (IOException ignored) {
            }
        });
        server.start();

        Path targetDb = tempDir.resolve("target.db");
        SqliteStore targetStore = new SqliteStore(targetDb.toString());
        SqliteSearchBackend targetReader = new SqliteSearchBackend(targetDb.toString(), 1);
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/internal/snapshot/2";

            SnapshotSyncService corruptSync = new SnapshotSyncService(
                    targetStore, targetReader, "",
                    v -> new SnapshotSyncService.Announcement(url, "0000000000000000", snapshotBytes.length),
                    Duration.ofSeconds(5));
            assertFalse(corruptSync.syncToVersion(2L), "mismatched SHA-256 must be rejected");
            assertEquals(0L, targetReader.servedVersion());

            SnapshotSyncService validSync = new SnapshotSyncService(
                    targetStore, targetReader, "",
                    v -> new SnapshotSyncService.Announcement(url, validSha, snapshotBytes.length),
                    Duration.ofSeconds(5));
            assertTrue(validSync.syncToVersion(2L));
            assertEquals(2L, targetReader.servedVersion());
            assertEquals(1, targetReader.search("voyage", null, null, null, 0, 10).total());
        } finally {
            targetReader.close();
            server.stop(0);
        }
    }

    @Test
    void rejectsNonSqlitePayloadWhenSha256UnavailableAndPreservesActiveIndex() throws Exception {
        // Arrange
        Path targetDb = tempDir.resolve("protected.db");
        SqliteStore targetStore = new SqliteStore(targetDb.toString());
        targetStore.saveBookIndex(new BookMetadata(1, "Protected Book", "Author", "en", 2020),
                Map.of("anchor", List.of(1)));
        SqliteSearchBackend targetReader = new SqliteSearchBackend(targetDb.toString(), 1);
        targetReader.markServedVersion(1L);

        byte[] invalidPayload = "<html><body>502 captive proxy page</body></html>".getBytes(StandardCharsets.UTF_8);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/snapshot/2", exchange -> {
            exchange.sendResponseHeaders(200, invalidPayload.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(invalidPayload);
            }
        });
        server.start();

        try {
            String urlTemplate = "http://127.0.0.1:" + server.getAddress().getPort() + "/internal/snapshot/%d";
            SnapshotSyncService sync = new SnapshotSyncService(targetStore, targetReader, urlTemplate);

            // Act
            boolean applied = sync.syncToVersion(2L);

            // Assert
            assertFalse(applied, "non-SQLite payload must be rejected before touching local store");
            assertEquals(1L, targetReader.servedVersion());
            assertEquals(1, targetReader.search("anchor", null, null, null, 0, 10).total());
        } finally {
            targetReader.close();
            server.stop(0);
        }
    }

    @Test
    void doesNotDowngradeLocalStoreWhenServedVersionAdvancesMidDownload() throws Exception {
        // Arrange: prepare v5 snapshot on remote publisher
        Path v5SourcePath = tempDir.resolve("v5-source.db");
        SqliteStore v5Source = new SqliteStore(v5SourcePath.toString());
        v5Source.saveBookIndex(new BookMetadata(50, "Stale V5 Book", "Old", "en", 2010),
                Map.of("stalevfive", List.of(1)));
        SnapshotStore snapshotStore = new SnapshotStore(tempDir.resolve("v5-snaps").toString());
        Path v5File = snapshotStore.publishSnapshot(5L, v5SourcePath.toString());
        byte[] v5Bytes = Files.readAllBytes(v5File);
        String v5Sha = SnapshotStore.sha256(v5File);

        Path localDb = tempDir.resolve("hybrid-local.db");
        SqliteStore localStore = new SqliteStore(localDb.toString());
        SqliteSearchBackend localReader = new SqliteSearchBackend(localDb.toString(), 1);
        localReader.markServedVersion(4L);

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/snapshot/5", exchange -> {
            try {
                // Simulate local hybrid IndexRebuilder publishing v6 while v5 HTTP download is in flight
                localStore.saveBookIndex(new BookMetadata(60, "Fresh V6 Book", "New", "en", 2025),
                        Map.of("freshvsix", List.of(1)));
                localReader.reloadPool();
                localReader.markServedVersion(6L);
            } catch (Exception e) {
                throw new IOException(e);
            }
            exchange.sendResponseHeaders(200, v5Bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(v5Bytes);
            }
        });
        server.start();

        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/internal/snapshot/5";
            SnapshotSyncService sync = new SnapshotSyncService(
                    localStore, localReader, "",
                    v -> new SnapshotSyncService.Announcement(url, v5Sha, v5Bytes.length),
                    Duration.ofSeconds(5));

            // Act
            boolean applied = sync.syncToVersion(5L);

            // Assert
            assertFalse(applied, "stale v5 snapshot must not overwrite newer local v6");
            assertEquals(6L, localReader.servedVersion());
            assertEquals(1, localReader.search("freshvsix", null, null, null, 0, 10).total());
            assertEquals(0, localReader.search("stalevfive", null, null, null, 0, 10).total());
        } finally {
            localReader.close();
            server.stop(0);
        }
    }
}
