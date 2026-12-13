package com.fourbytees.indexing.http;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.BookMetadata;
import com.fourbytees.common.spi.IndexWriter;
import com.fourbytees.common.spi.RebuildSession;
import com.fourbytees.indexing.service.IndexRebuilder;
import com.fourbytees.indexing.service.IndexingFixture;
import com.fourbytees.indexing.service.IndexingOrchestrator;
import io.javalin.Javalin;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IndexHandlersTest {
    private final HttpClient client = HttpClient.newHttpClient();

    @Test
    void returnsSanitized503And500AcrossUpdateRebuildAndStatusOnBackendFailures() throws Exception {
        IndexingFixture fixture = new IndexingFixture();
        fixture.downloaded(10, "ocean whale voyage");

        IndexWriter failingStorageWriter = new IndexWriter() {
            @Override
            public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) {
                throw new StorageException("sqlite-secret-internal-path");
            }
            @Override
            public RebuildSession beginRebuild() throws IOException {
                throw new StorageException("rebuild-secret-internal-path");
            }
            @Override
            public int indexedBooksCount() {
                throw new StorageException("count-secret-internal-path");
            }
            @Override
            public double sizeMb() {
                throw new StorageException("size-secret-internal-path");
            }
        };

        IndexingOrchestrator storageFailOrch = new IndexingOrchestrator(
                fixture.config, fixture.coord, fixture.documents, failingStorageWriter,
                fixture.publisher, fixture.ledger, "node-1");
        IndexRebuilder storageFailRebuilder = new IndexRebuilder(
                failingStorageWriter, fixture.coord, storageFailOrch, 1, 5_000, 5_000, fixture.ledger);

        Javalin app = startApp(new IndexHandlers(storageFailOrch, () -> failingStorageWriter, storageFailRebuilder, () -> true));
        try {
            HttpResponse<String> zeroId = post(app.port(), "/internal/index/update/0");
            assertEquals(400, zeroId.statusCode(), zeroId.body());
            HttpResponse<String> negativeId = post(app.port(), "/internal/index/update/-3");
            assertEquals(400, negativeId.statusCode(), negativeId.body());

            HttpResponse<String> notFound = post(app.port(), "/internal/index/update/999");
            assertEquals(404, notFound.statusCode(), notFound.body());

            HttpResponse<String> update503 = post(app.port(), "/internal/index/update/10");
            assertEquals(503, update503.statusCode(), update503.body());
            assertFalse(update503.body().contains("sqlite-secret-internal-path"));

            HttpResponse<String> status503 = get(app.port(), "/internal/index/status");
            assertEquals(503, status503.statusCode(), status503.body());
            assertFalse(status503.body().contains("count-secret-internal-path"));

            HttpResponse<String> rebuild503 = post(app.port(), "/internal/index/rebuild");
            assertEquals(503, rebuild503.statusCode(), rebuild503.body());
            assertFalse(rebuild503.body().contains("rebuild-secret-internal-path"));
        } finally {
            storageFailRebuilder.shutdown();
            app.stop();
        }
    }

    @Test
    void returnsSanitized500OnUnexpectedRuntimeFailure() throws Exception {
        IndexingFixture fixture = new IndexingFixture();
        fixture.downloaded(11, "mountain snow");

        IndexWriter runtimeFailWriter = new IndexWriter() {
            @Override
            public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) {
                throw new IllegalStateException("unexpected-internal-detail");
            }
            @Override
            public RebuildSession beginRebuild() {
                throw new IllegalStateException("unexpected-rebuild-detail");
            }
            @Override
            public int indexedBooksCount() {
                throw new IllegalStateException("unexpected-status-detail");
            }
            @Override
            public double sizeMb() {
                return 0.0;
            }
        };

        IndexingOrchestrator orch = new IndexingOrchestrator(
                fixture.config, fixture.coord, fixture.documents, runtimeFailWriter,
                fixture.publisher, fixture.ledger, "node-1");
        IndexRebuilder rebuilder = new IndexRebuilder(
                runtimeFailWriter, fixture.coord, orch, 1, 5_000, 5_000, fixture.ledger);

        Javalin app = startApp(new IndexHandlers(orch, () -> runtimeFailWriter, rebuilder, () -> true));
        try {
            HttpResponse<String> update500 = post(app.port(), "/internal/index/update/11");
            assertEquals(500, update500.statusCode(), update500.body());
            assertTrue(update500.body().contains("Internal server error"));
            assertFalse(update500.body().contains("unexpected-internal-detail"));

            HttpResponse<String> status500 = get(app.port(), "/internal/index/status");
            assertEquals(500, status500.statusCode(), status500.body());
            assertTrue(status500.body().contains("Internal server error"));
            assertFalse(status500.body().contains("unexpected-status-detail"));

            HttpResponse<String> rebuild500 = post(app.port(), "/internal/index/rebuild");
            assertEquals(500, rebuild500.statusCode(), rebuild500.body());
            assertFalse(rebuild500.body().contains("unexpected-rebuild-detail"));
        } finally {
            rebuilder.shutdown();
            app.stop();
        }
    }

    private static Javalin startApp(IndexHandlers handlers) throws Exception {
        int port;
        try (ServerSocket s = new ServerSocket(0)) {
            port = s.getLocalPort();
        }
        return Javalin.create(cfg -> cfg.showJavalinBanner = false)
                .post("/internal/index/update/{id}", handlers::updateSingle)
                .post("/internal/index/rebuild", handlers::rebuildAll)
                .get("/internal/index/status", handlers::status)
                .start(port);
    }

    private HttpResponse<String> post(int port, String path) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .POST(HttpRequest.BodyPublishers.noBody()).build();
        return client.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(int port, String path) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .GET().build();
        return client.send(req, HttpResponse.BodyHandlers.ofString());
    }
}
