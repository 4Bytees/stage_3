package com.fourbytees.ingestion.http;

import com.fourbytees.common.http.ApiErrors;
import com.fourbytees.common.model.CrawlTask;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.ingestion.outbox.OutboxService;
import com.fourbytees.ingestion.queue.CrawlTaskQueue;
import com.google.gson.Gson;
import io.javalin.http.Context;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.BooleanSupplier;

public class IngestionHandlers {
    private static final Logger log = LoggerFactory.getLogger(IngestionHandlers.class);
    private static final long DEFAULT_WAIT_MS = 30_000L;

    private final CrawlTaskQueue queue;
    private final DocumentStore documents;
    private final OutboxService outbox;
    private final BooleanSupplier roleEnabled;
    private final Gson gson = new Gson();

    public IngestionHandlers(CrawlTaskQueue queue, DocumentStore documents, OutboxService outbox,
                             BooleanSupplier roleEnabled) {
        this.queue = queue;
        this.documents = documents;
        this.outbox = outbox;
        this.roleEnabled = roleEnabled;
    }

    private void json(Context ctx, int status, Object body) {
        ctx.status(status).contentType("application/json").result(gson.toJson(body));
    }

    private void handleFailure(Context ctx, String operation, Throwable failure) {
        log.error("Failure while executing {}", operation, failure);
        json(ctx, ApiErrors.statusForFailure(failure), ApiErrors.bodyForFailure(failure));
    }

    private boolean roleOff(Context ctx) {
        if (roleEnabled.getAsBoolean()) return false;
        json(ctx, 503, ApiErrors.serviceUnavailable("Role 'crawl' is not enabled on this node."));
        return true;
    }

    private static Integer parseId(String raw) {
        try {
            int id = Integer.parseInt(raw);
            return id > 0 ? id : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public void ingest(Context ctx) {
        if (roleOff(ctx)) return;
        Integer bookId = parseId(ctx.pathParam("id"));
        if (bookId == null) {
            json(ctx, 400, ApiErrors.badRequest("Invalid book ID format."));
            return;
        }
        try {
            if (documents.exists(bookId)) {
                boolean claimedAndUnpublished = !documents.isPublished(bookId)
                        && queue.get(bookId)
                                .map(t -> t.status() == CrawlTask.Status.CLAIMED)
                                .orElse(false);
                if (!claimedAndUnpublished) {
                    boolean published = outbox.publish(bookId);
                    Map<String, Object> body = new LinkedHashMap<>();
                    body.put("book_id", bookId);
                    body.put("published", published);
                    if (published) {
                        body.put("status", "already_downloaded");
                        json(ctx, 200, body);
                    } else {
                        body.put("status", "publish_pending");
                        body.put("message", "Document is stored, but event publication to broker failed; outbox will retry.");
                        json(ctx, 503, body);
                    }
                    return;
                }
            }
            CrawlTaskQueue.EnqueueResult enqueued = queue.enqueue(bookId);
            long waitMs = waitMillis(ctx.queryParam("wait"));
            if (waitMs <= 0) {
                json(ctx, 202, queuedBody(bookId, enqueued));
                return;
            }
            long deadline = System.currentTimeMillis() + waitMs;
            while (System.currentTimeMillis() < deadline) {
                if (tryRespondTerminalWaitState(ctx, bookId)) {
                    return;
                }
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            if (tryRespondTerminalWaitState(ctx, bookId)) {
                return;
            }
            if (documents.exists(bookId) && !documents.isPublished(bookId)) {
                respondPublishPending(ctx, bookId,
                        "Document downloaded, but event publication to broker is still pending.");
                return;
            }
            json(ctx, 202, queuedBody(bookId, enqueued));
        } catch (RuntimeException e) {
            handleFailure(ctx, "POST /ingest/" + bookId, e);
        }
    }

    private boolean tryRespondTerminalWaitState(Context ctx, int bookId) {
        Optional<CrawlTask> task = queue.get(bookId);
        if (documents.exists(bookId)) {
            if (documents.isPublished(bookId)) {
                respondDownloaded(ctx, bookId);
                return true;
            }
            boolean taskCompleted = task.isEmpty() || task.get().status() == CrawlTask.Status.DONE;
            if (taskCompleted) {
                if (outbox.publish(bookId)) {
                    respondDownloaded(ctx, bookId);
                } else {
                    respondPublishPending(ctx, bookId,
                            "Document downloaded, but event publication to broker failed; outbox will retry.");
                }
                return true;
            }
        }
        if (task.isPresent() && task.get().status() == CrawlTask.Status.FAILED) {
            String error = String.valueOf(task.get().error());
            if (error.contains("HTTP 404")) {
                json(ctx, 404, Map.of("book_id", bookId, "status", "FAILED_404"));
            } else {
                log.error("Crawl task failed for book {}: {}", bookId, error);
                json(ctx, 500, ApiErrors.internalServerError());
            }
            return true;
        }
        return false;
    }

    private void respondDownloaded(Context ctx, int bookId) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("book_id", bookId);
        body.put("status", "downloaded");
        body.put("published", true);
        body.put("path", "document:" + bookId);
        json(ctx, 200, body);
    }

    private void respondPublishPending(Context ctx, int bookId, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("book_id", bookId);
        body.put("status", "publish_pending");
        body.put("published", false);
        body.put("path", "document:" + bookId);
        body.put("message", message);
        json(ctx, 503, body);
    }

    private static long waitMillis(String raw) {
        if (raw == null || raw.isBlank() || "false".equalsIgnoreCase(raw)) return 0L;
        if ("true".equalsIgnoreCase(raw)) return DEFAULT_WAIT_MS;
        try {
            return Math.max(0L, Math.min(Long.parseLong(raw.trim()), 300_000L));
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    private static Map<String, Object> queuedBody(int bookId, CrawlTaskQueue.EnqueueResult result) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("book_id", bookId);
        body.put("status", result.outcome() == CrawlTaskQueue.EnqueueOutcome.ALREADY_QUEUED ? "already_queued" : "queued");
        body.put("task_id", result.task().taskId());
        return body;
    }

    public void status(Context ctx) {
        if (roleOff(ctx)) return;
        Integer bookId = parseId(ctx.pathParam("id"));
        if (bookId == null) {
            json(ctx, 400, ApiErrors.badRequest("Invalid book ID format."));
            return;
        }
        try {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("book_id", bookId);
            if (documents.exists(bookId)) {
                body.put("status", "available");
                body.put("published", documents.isPublished(bookId));
            } else {
                Optional<CrawlTask> task = queue.get(bookId);
                if (task.isEmpty()) {
                    body.put("status", "not_found");
                } else {
                    body.put("status", task.get().status() == CrawlTask.Status.FAILED ? "failed" : "queued");
                    body.put("task_id", task.get().taskId());
                    body.put("claimed_by", task.get().claimedBy());
                    body.put("attempts", task.get().attempts());
                }
            }
            json(ctx, 200, body);
        } catch (RuntimeException e) {
            handleFailure(ctx, "GET /ingest/status/" + bookId, e);
        }
    }

    public void list(Context ctx) {
        if (roleOff(ctx)) return;
        try {
            var ids = documents.listIds();
            json(ctx, 200, Map.of("count", ids.size(), "books", ids));
        } catch (RuntimeException e) {
            handleFailure(ctx, "GET /ingest/list", e);
        }
    }

    public void tasks(Context ctx) {
        if (roleOff(ctx)) return;
        CrawlTask.Status filter = null;
        String status = ctx.queryParam("status");
        if (status != null && !status.isBlank()) {
            try {
                filter = CrawlTask.Status.valueOf(status.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                json(ctx, 400, ApiErrors.badRequest("Unknown status '" + status + "'."));
                return;
            }
        }
        int limit = 100;
        String limitRaw = ctx.queryParam("limit");
        if (limitRaw != null && !limitRaw.isBlank()) {
            try {
                limit = Math.max(1, Math.min(1000, Integer.parseInt(limitRaw.trim())));
            } catch (NumberFormatException e) {
                json(ctx, 400, ApiErrors.badRequest("Parameter 'limit' must be an integer."));
                return;
            }
        }
        try {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("stats", queue.stats());
            body.put("tasks", queue.list(filter, limit));
            json(ctx, 200, body);
        } catch (RuntimeException e) {
            handleFailure(ctx, "GET /ingest/tasks", e);
        }
    }
}
