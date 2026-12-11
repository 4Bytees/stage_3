package com.fourbytees.ingestion.http;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.coord.memory.InMemoryCoordination;
import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.CrawlTask;
import com.fourbytees.common.model.DocumentRecord;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.store.KvDocumentStore;
import com.fourbytees.ingestion.outbox.OutboxService;
import com.fourbytees.ingestion.queue.CrawlTaskQueue;
import com.google.gson.Gson;
import io.javalin.Javalin;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNull;



class IngestionHandlersTest {
    private final Gson gson = new Gson();
    private final HttpClient client = HttpClient.newHttpClient();

    @Test
    @SuppressWarnings("unchecked")
    void existingDocumentReturns503PublishPendingWhenBrokerIsDownAnd200WhenUp() throws Exception {
        InMemoryCoordination coord = new InMemoryCoordination();
        DocumentStore documents = new KvDocumentStore(coord.<Integer, DocumentRecord>map("documents"), "test");
        CrawlTaskQueue queue = new CrawlTaskQueue(coord.map(SystemConstants.MAP_CRAWL_TASKS), 60_000, 3);
        AtomicBoolean brokerUp = new AtomicBoolean(false);
        OutboxService outbox = new OutboxService(
                documents, coord.map(SystemConstants.MAP_BOOK_STATE),
                coord.keyedLock(SystemConstants.LOCKS_PUBLISH),
                (q, payload, persistent) -> {
                    if (!brokerUp.get()) throw new IllegalStateException("broker down secret");
                });
        documents.saveIfAbsent(5, "header", "body", "node-1");

        Javalin app = startApp(new IngestionHandlers(queue, documents, outbox, () -> true));
        try {
            HttpResponse<String> downResp = post(app.port(), "/ingest/5");
            assertEquals(503, downResp.statusCode(), downResp.body());
            Map<String, Object> downJson = gson.fromJson(downResp.body(), Map.class);
            assertEquals("publish_pending", downJson.get("status"));
            assertEquals(Boolean.FALSE, downJson.get("published"));
            assertFalse(downResp.body().contains("broker down secret"));

            brokerUp.set(true);
            HttpResponse<String> upResp = post(app.port(), "/ingest/5");
            assertEquals(200, upResp.statusCode(), upResp.body());
            Map<String, Object> upJson = gson.fromJson(upResp.body(), Map.class);
            assertEquals("already_downloaded", upJson.get("status"));
            assertEquals(Boolean.TRUE, upJson.get("published"));
        } finally {
            app.stop();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void waitModeDoesNotConfirmPublishedWhenBrokerFailsAndSanitizesCrawlFailure() throws Exception {
        InMemoryCoordination coord = new InMemoryCoordination();
        DocumentStore documents = new KvDocumentStore(coord.<Integer, DocumentRecord>map("documents"), "test");
        CrawlTaskQueue queue = new CrawlTaskQueue(coord.map(SystemConstants.MAP_CRAWL_TASKS), 60_000, 1);
        OutboxService failingOutbox = new OutboxService(
                documents, coord.map(SystemConstants.MAP_BOOK_STATE),
                coord.keyedLock(SystemConstants.LOCKS_PUBLISH),
                (q, payload, persistent) -> { throw new IllegalStateException("broker unreachable"); });

        Javalin app = startApp(new IngestionHandlers(queue, documents, failingOutbox, () -> true));
        try {
            // Simulate async crawl storing doc 12 and marking task DONE while broker stays down
            Thread worker = new Thread(() -> {
                try {
                    Thread.sleep(60);
                    CrawlTask task = queue.claimNext("node-1").orElseThrow();
                    documents.saveIfAbsent(12, "h", "b", "node-1");
                    queue.complete(task);
                } catch (Exception ignored) {
                }
            });
            worker.start();

            HttpResponse<String> waitResp = post(app.port(), "/ingest/12?wait=2000");
            worker.join(2_000);
            assertEquals(503, waitResp.statusCode(), waitResp.body());
            Map<String, Object> waitJson = gson.fromJson(waitResp.body(), Map.class);
            assertEquals("publish_pending", waitJson.get("status"));
            assertEquals(Boolean.FALSE, waitJson.get("published"));

            // Simulate non-404 crawl failure with sensitive message -> must return sanitized 500
            Thread failingWorker = new Thread(() -> {
                try {
                    Thread.sleep(60);
                    CrawlTask task = queue.claimNext("node-1").orElseThrow();
                    queue.fail(task, "jdbc://secret-internal-token", false);
                } catch (Exception ignored) {
                }
            });
            failingWorker.start();

            HttpResponse<String> failResp = post(app.port(), "/ingest/13?wait=2000");
            failingWorker.join(2_000);
            assertEquals(500, failResp.statusCode(), failResp.body());
            assertTrue(failResp.body().contains("Internal server error"));
            assertFalse(failResp.body().contains("secret-internal-token"));
        } finally {
            app.stop();
        }
    }

    @Test
    void storageExceptionReturns503SanitizedJsonAcrossIngestionEndpoints() throws Exception {
        InMemoryCoordination coord = new InMemoryCoordination();
        CrawlTaskQueue queue = new CrawlTaskQueue(coord.map(SystemConstants.MAP_CRAWL_TASKS), 60_000, 3);
        DocumentStore failingStore = new DocumentStore() {
            @Override public boolean saveIfAbsent(int bookId, String header, String body, String storedBy) {
                throw new StorageException("disk-secret-path");
            }
            @Override public boolean exists(int bookId) { throw new StorageException("disk-secret-path"); }
            @Override public Optional<DocumentRecord> get(int bookId) { throw new StorageException("disk-secret-path"); }
            @Override public List<Integer> listIds() { throw new StorageException("disk-secret-path"); }
            @Override public boolean isPublished(int bookId) { throw new StorageException("disk-secret-path"); }
            @Override public void markPublished(int bookId) { throw new StorageException("disk-secret-path"); }
            @Override public List<Integer> listUnpublishedIds() { throw new StorageException("disk-secret-path"); }
            @Override public String describe() { return "failing"; }
        };
        OutboxService outbox = new OutboxService(failingStore, coord.map(SystemConstants.MAP_BOOK_STATE),
                coord.keyedLock(SystemConstants.LOCKS_PUBLISH), (q, p, pers) -> {});

        Javalin app = startApp(new IngestionHandlers(queue, failingStore, outbox, () -> true));
        try {
            HttpResponse<String> ingestResp = post(app.port(), "/ingest/1");
            assertEquals(503, ingestResp.statusCode(), ingestResp.body());
            assertFalse(ingestResp.body().contains("disk-secret-path"));

            HttpResponse<String> listResp = get(app.port(), "/ingest/list");
            assertEquals(503, listResp.statusCode(), listResp.body());
            assertFalse(listResp.body().contains("disk-secret-path"));

            HttpResponse<String> statusResp = get(app.port(), "/ingest/status/1");
            assertEquals(503, statusResp.statusCode(), statusResp.body());
            assertFalse(statusResp.body().contains("disk-secret-path"));
        } finally {
            app.stop();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void waitModeReturns200WhenCrawlCompletesDuringFinalSleepAndSkipsHttpPublishWhileClaimed() throws Exception {
        // Arrange
        InMemoryCoordination coord = new InMemoryCoordination();
        DocumentStore documents = new KvDocumentStore(coord.<Integer, DocumentRecord>map("documents"), "test");
        CrawlTaskQueue queue = new CrawlTaskQueue(coord.map(SystemConstants.MAP_CRAWL_TASKS), 60_000, 3);
        AtomicInteger brokerCalls = new AtomicInteger();
        OutboxService outbox = new OutboxService(
                documents, coord.map(SystemConstants.MAP_BOOK_STATE),
                coord.keyedLock(SystemConstants.LOCKS_PUBLISH),
                (q, payload, persistent) -> brokerCalls.incrementAndGet());

        Javalin app = startApp(new IngestionHandlers(queue, documents, outbox, () -> true));
        try {
            // Case 1: wait=20ms expires during the 100ms poll sleep, after worker stores & publishes
            java.util.concurrent.atomic.AtomicReference<Throwable> workerError =
                    new java.util.concurrent.atomic.AtomicReference<>();
            Thread fastFinisher = new Thread(() -> {
                try {
                    long claimDeadline = System.currentTimeMillis() + 2_000;
                    CrawlTask task = null;
                    while (task == null && System.currentTimeMillis() < claimDeadline) {
                        task = queue.claimNext("node-1").orElse(null);
                        if (task == null) {
                            Thread.sleep(5);
                        }
                    }
                    if (task == null) {
                        throw new IllegalStateException("Task 21 was never enqueued within 2s");
                    }
                    Thread.sleep(25);
                    documents.saveIfAbsent(21, "h", "b", "node-1");
                    outbox.publish(21);
                    queue.complete(task);
                } catch (Throwable t) {
                    workerError.set(t);
                }
            });
            fastFinisher.start();

            // Act 1
            HttpResponse<String> boundaryResp = post(app.port(), "/ingest/21?wait=20");
            fastFinisher.join(2_000);

            // Assert 1
            assertNull(workerError.get(), "Background finisher failed");
            assertEquals(200, boundaryResp.statusCode(), boundaryResp.body());

            Map<String, Object> boundaryJson = gson.fromJson(boundaryResp.body(), Map.class);
            assertEquals("downloaded", boundaryJson.get("status"));
            assertEquals(Boolean.TRUE, boundaryJson.get("published"));

            // Case 2: task stays CLAIMED with stored doc while crawler hasn't published yet -> HTTP thread must not contend on outbox
            brokerCalls.set(0);
            queue.enqueue(22);
            queue.claimNext("node-2").orElseThrow();
            documents.saveIfAbsent(22, "h", "b", "node-2");

            // Act 2
            HttpResponse<String> claimedResp = post(app.port(), "/ingest/22?wait=30");

            // Assert 2
            assertEquals(503, claimedResp.statusCode(), claimedResp.body());
            assertEquals(0, brokerCalls.get(), "HTTP wait thread must not call outbox.publish while task is still CLAIMED");
        } finally {
            app.stop();
        }
    }

    private static Javalin startApp(IngestionHandlers handlers) throws Exception {
        int port;
        try (ServerSocket s = new ServerSocket(0)) {
            port = s.getLocalPort();
        }
        return Javalin.create(cfg -> cfg.showJavalinBanner = false)
                .post("/ingest/{id}", handlers::ingest)
                .get("/ingest/status/{id}", handlers::status)
                .get("/ingest/list", handlers::list)
                .get("/ingest/tasks", handlers::tasks)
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
