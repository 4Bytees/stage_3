package com.fourbytees.worker.http;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.http.ApiErrors;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.common.node.TaskIds;
import com.fourbytees.common.node.TaskLedger;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.IndexBackend;
import com.fourbytees.worker.config.WorkerConfig;
import com.google.gson.Gson;
import io.javalin.Javalin;
import io.javalin.http.Context;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.util.regex.Pattern;

/**
 * Shared HTTP middleware, response serialization, tracing headers, and global sanitized
 * exception handlers used by all worker domain routers.
 */
final class WorkerHttpSupport {
    private static final Logger log = LoggerFactory.getLogger(WorkerHttpSupport.class);
    private static final String ATTR_START = "t0";
    private static final String HEADER_REQUEST_ID = "X-Request-Id";
    private static final String HEADER_NODE_ID = "X-Node-Id";
    private static final Pattern SAFE_REQUEST_ID = Pattern.compile("^[A-Za-z0-9._:-]{1,80}$");

    private final WorkerConfig config;
    private final NodeIdentity identity;
    private final Coordination coordination;
    private final TaskLedger ledger;
    private final IndexBackend backend;
    private final String workerId;
    private final String nodeHost;
    private final Gson gson = new Gson();

    WorkerHttpSupport(WorkerConfig config, NodeIdentity identity, Coordination coordination,
                      TaskLedger ledger, IndexBackend backend) {
        this.config = config;
        this.identity = identity;
        this.coordination = coordination;
        this.ledger = ledger;
        this.backend = backend;
        this.workerId = config.workerId.isBlank() ? identity.nodeId() : config.workerId;
        this.nodeHost = config.nodeHost.isBlank()
                ? (identity.address() == null || identity.address().isBlank() ? identity.hostname() : identity.address())
                : config.nodeHost;
    }

    void registerMiddleware(Javalin app) {
        app.before(this::beforeRequest);
        app.after(this::afterRequest);
        app.exception(StorageException.class, (e, ctx) -> {
            log.error("Storage failure while handling {} {}", ctx.method(), ctx.path(), e);
            json(ctx, 503, ApiErrors.storageUnavailable());
        });
        app.exception(Exception.class, (e, ctx) -> {
            log.error("Unhandled failure while handling {} {}", ctx.method(), ctx.path(), e);
            json(ctx, ApiErrors.statusForFailure(e), ApiErrors.bodyForFailure(e));
        });
    }

    void json(Context ctx, int status, Object body) {
        ctx.status(status).contentType("application/json").result(gson.toJson(body));
    }

    Gson gson() {
        return gson;
    }

    String workerId() {
        return workerId;
    }

    String nodeHost() {
        return nodeHost;
    }

    long safeServedVersion() {
        try {
            return backend.reader().servedVersion();
        } catch (RuntimeException e) {
            return -1L;
        }
    }

    long safeIndexCounter() {
        try {
            return coordination.indexVersion().current();
        } catch (RuntimeException e) {
            return -1L;
        }
    }

    private void beforeRequest(Context ctx) {
        String rawRequestId = ctx.header(HEADER_REQUEST_ID);
        String requestId = isValidRequestId(rawRequestId) ? rawRequestId.trim() : TaskIds.newRequestId();
        MDC.put("requestId", requestId);
        MDC.put("worker_id", workerId);
        MDC.put("node_host", nodeHost);
        ctx.attribute(ATTR_START, System.nanoTime());
        ctx.header(HEADER_REQUEST_ID, requestId);
        ctx.header(HEADER_NODE_ID, identity.nodeId());
    }

    private void afterRequest(Context ctx) {
        try {
            ctx.header("X-Worker-Id", workerId);
            ctx.header("X-Node-Host", nodeHost);
            if (isSearchOrIndexOperation(ctx.path())) {
                ctx.header("X-Served-Version", String.valueOf(safeServedVersion()));
            }
            Long t0 = ctx.attribute(ATTR_START);
            long ms = t0 == null ? -1 : (System.nanoTime() - t0) / 1_000_000;
            String path = ctx.path();
            if (!path.equals("/health") && !path.equals("/ready")) {
                log.info("HTTP {} {} -> {} in {}ms", ctx.method(), path, ctx.statusCode(), ms);
            }
            boolean traced = path.equals("/search") && (config.traceSearch || "1".equals(ctx.header("X-Trace")));
            if (traced) {
                String requestId = MDC.get("requestId");
                try (TaskLedger.Scope scope = ledger.begin(SystemConstants.TASK_SEARCH, 0, "search-" + requestId)) {
                    scope.detail("q=" + ctx.queryParam("q") + " status=" + ctx.statusCode() + " ms=" + ms);
                } catch (RuntimeException e) {
                    log.debug("Skipped search trace ledger recording: {}", e.toString());
                }
            }
        } finally {
            MDC.remove("requestId");
            MDC.remove("worker_id");
            MDC.remove("node_host");
        }
    }

    private static boolean isValidRequestId(String candidate) {
        return candidate != null && SAFE_REQUEST_ID.matcher(candidate.trim()).matches();
    }

    private static boolean isSearchOrIndexOperation(String path) {
        return path.equals("/search") || path.equals("/search/filters") || path.startsWith("/books/")
                || path.startsWith("/internal/index/");
    }
}
