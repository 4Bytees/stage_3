package com.fourbytees.worker.http;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.common.node.TaskLedger;
import com.fourbytees.common.spi.ClusterDiagnosticsSupport;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.spi.IndexBackend;
import com.fourbytees.common.spi.SnapshotSupport;
import com.fourbytees.ingestion.queue.CrawlTaskQueue;
import com.fourbytees.worker.config.WorkerConfig;
import com.fourbytees.worker.role.RoleManager;
import io.javalin.Javalin;
import io.javalin.http.Context;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Worker lifecycle and identity endpoints: {@code /health}, {@code /ready}, {@code /whoami}, and {@code /status}.
 */
final class HealthAndIdentityRoutes {
    private final WorkerConfig config;
    private final NodeIdentity identity;
    private final Coordination coordination;
    private final RoleManager roles;
    private final TaskLedger ledger;
    private final CrawlTaskQueue queue;
    private final DocumentStore documents;
    private final IndexBackend backend;
    private final SnapshotSupport snapshotSupport;
    private final ClusterDiagnosticsSupport clusterDiagnostics;
    private final AtomicLong lastFreshnessMs;
    private final Supplier<Map<String, Object>> clusterSummary;
    private final WorkerHttpSupport http;

    HealthAndIdentityRoutes(WorkerConfig config, NodeIdentity identity, Coordination coordination, RoleManager roles,
                            TaskLedger ledger, CrawlTaskQueue queue, DocumentStore documents, IndexBackend backend,
                            SnapshotSupport snapshotSupport, ClusterDiagnosticsSupport clusterDiagnostics,
                            AtomicLong lastFreshnessMs, Supplier<Map<String, Object>> clusterSummary,
                            WorkerHttpSupport http) {
        this.config = config;
        this.identity = identity;
        this.coordination = coordination;
        this.roles = roles;
        this.ledger = ledger;
        this.queue = queue;
        this.documents = documents;
        this.backend = backend;
        this.snapshotSupport = snapshotSupport;
        this.clusterDiagnostics = clusterDiagnostics;
        this.lastFreshnessMs = lastFreshnessMs;
        this.clusterSummary = clusterSummary;
        this.http = http;
    }

    void register(Javalin app) {
        app.get("/health", this::health);
        app.get("/ready", this::ready);
        app.get("/whoami", this::whoami);
        app.get("/status", this::status);
    }

    private void health(Context ctx) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("service", "worker");
        body.put("status", "running");
        body.put("nodeId", identity.nodeId());
        body.put("workerId", http.workerId());
        body.put("nodeHost", http.nodeHost());
        http.json(ctx, 200, body);
    }

    private void ready(Context ctx) {
        Map<String, Object> checks = new LinkedHashMap<>();
        boolean ready = true;
        List<String> reasons = new ArrayList<>();

        boolean searchActive = roles.isActive(SystemConstants.ROLE_SEARCH);
        checks.put("searchRoleActive", searchActive);
        if (!searchActive) {
            ready = false;
            reasons.add("search role is not active");
        } else {
            boolean healthy;
            try {
                healthy = backend.reader().isHealthy();
            } catch (RuntimeException e) {
                healthy = false;
                reasons.add("index backend health check failed");
            }
            checks.put("indexBackendHealthy", healthy);
            if (!healthy) {
                ready = false;
                reasons.add("index backend is not healthy");
            }

            long served;
            try {
                served = backend.reader().servedVersion();
            } catch (RuntimeException e) {
                served = -1L;
                ready = false;
                reasons.add("failed to read served index version");
            }
            long counter = http.safeIndexCounter();
            long published = safePublishedVersion(counter);
            checks.put("servedIndexVersion", served);
            checks.put("publishedIndexVersion", published);
            checks.put("indexCounter", counter);
            long lag = published >= 0 && served >= 0 ? Math.max(0L, published - served) : Long.MAX_VALUE;
            checks.put("indexVersionTolerance", config.readyVersionTolerance);
            if (served < 0 || published < 0 || lag > config.readyVersionTolerance) {
                ready = false;
                reasons.add("served index version " + served + " is behind published version " + published
                        + " by " + lag + " (allowed tolerance " + config.readyVersionTolerance + ")");
            }
        }

        if (clusterDiagnostics != null) {
            try {
                ClusterDiagnosticsSupport.ReadinessStatus pr = clusterDiagnostics.checkReadinessStatus();
                checks.put("hazelcastRunning", pr.hazelcastRunning());
                checks.put("partitionTableInitialized", pr.partitionTableInitialized());
                checks.put("localMemberSafe", pr.localMemberSafe());
                checks.put("clusterSafe", pr.clusterSafe());
                checks.put("localPartitions", pr.localPartitions());
                checks.put("totalPartitions", pr.totalPartitions());
                checks.put("partitionLostCount", pr.partitionLostCount());
                if (!pr.ready()) {
                    ready = false;
                    for (String reason : pr.reasons()) {
                        if (!reasons.contains(reason)) {
                            reasons.add(reason);
                        }
                    }
                }
            } catch (RuntimeException e) {
                checks.put("hazelcastRunning", false);
                ready = false;
                reasons.add("cluster diagnostics readiness check failed");
            }
        }

        try {
            int clusterSize = coordination.clusterInfo().size();
            checks.put("clusterSize", clusterSize);
            checks.put("coordinationHealthy", clusterSize > 0);
            if (clusterSize <= 0) {
                ready = false;
                reasons.add("cluster coordination has no connected members");
            }
        } catch (RuntimeException e) {
            checks.put("clusterSize", 0);
            checks.put("coordinationHealthy", false);
            ready = false;
            reasons.add("cluster coordination unavailable");
        }

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ready", ready);
        body.put("nodeId", identity.nodeId());
        body.put("workerId", http.workerId());
        body.put("nodeHost", http.nodeHost());
        body.put("roles", roles.activeRoles());
        body.put("checks", checks);
        if (!ready) {
            body.put("reasons", reasons);
        }
        http.json(ctx, ready ? 200 : 503, body);
    }

    private long safePublishedVersion(long counterFallback) {
        if (snapshotSupport == null) {
            return counterFallback;
        }
        try {
            return snapshotSupport.publishedSnapshotVersion();
        } catch (RuntimeException e) {
            return -1L;
        }
    }

    private void whoami(Context ctx) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("nodeId", identity.nodeId());
        body.put("workerId", http.workerId());
        body.put("nodeHost", http.nodeHost());
        body.put("hostname", identity.hostname());
        body.put("address", identity.address());
        body.put("pid", identity.pid());
        body.put("port", config.port);
        body.put("startedAt", identity.startedAt().toString());
        body.put("uptimeSeconds", identity.uptimeSeconds());
        body.put("java", NodeIdentity.javaRuntime());
        body.put("roles", roles.activeRoles());
        body.put("configuredRoles", config.initialRoles);
        body.put("indexBackend", backend.name());
        body.put("documentStore", documents.describe());
        body.put("indexVersion", coordination.indexVersion().current());
        body.put("tasksExecutedHere", ledger.executedHereByType());
        body.put("crawlQueue", queue.stats());
        body.put("cluster", clusterSummary.get());
        http.json(ctx, 200, body);
    }

    private void status(Context ctx) {
        boolean healthy;
        try {
            healthy = backend.reader().isHealthy();
        } catch (RuntimeException e) {
            healthy = false;
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("service", "worker");
        body.put("status", healthy ? "running" : "degraded");
        body.put("nodeId", identity.nodeId());
        body.put("index_status", healthy ? "connected" : "error");
        body.put("active_index_version", http.safeIndexCounter());
        body.put("served_index_version", http.safeServedVersion());
        body.put("last_freshness_ms", lastFreshnessMs.get());
        body.put("roles", roles.statuses());
        http.json(ctx, 200, body);
    }
}
