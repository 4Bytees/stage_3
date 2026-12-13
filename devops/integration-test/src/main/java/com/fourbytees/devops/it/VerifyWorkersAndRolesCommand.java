package com.fourbytees.devops.it;

import com.fourbytees.devops.monitor.ArgParser;
import com.fourbytees.devops.monitor.DevopsHttp;
import com.fourbytees.devops.monitor.RunArtifacts;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Pure-Java replacement for {@code scripts/verify_workers_and_roles.py}.
 * Exercises ingest, index, and search on configured workers, captures worker attribution headers
 * ({@code X-Worker-Id}, {@code X-Node-Host}, {@code X-Served-Version}, {@code X-Request-Id}, {@code task_id}),
 * applies an in-place live role change without restart, restores original roles, and saves JSON/CSV/MD evidence.
 */
public final class VerifyWorkersAndRolesCommand {
    private VerifyWorkersAndRolesCommand() {}

    @SuppressWarnings("unchecked")
    public static int run(String[] args) throws Exception {
        ArgParser parser = ArgParser.parse(args, Set.of());
        if (parser.isHelpRequested()) {
            System.out.println("Usage: java -jar devops-integration-test.jar verify-workers-roles --workers-json <path> [options]");
            System.out.println("Options:");
            System.out.println("  --workers-json <path>   JSON config listing ingest, index, search, and role_worker endpoints");
            System.out.println("  --roles <csv>           Temporary roles for in-place role test (default: auto-selected opposite of active roles)");
            System.out.println("  --run-id <id>           Run identifier (default: UTC timestamp)");
            System.out.println("  --runs-dir <path>       Output root directory (default: results/runs)");
            return 0;
        }
        Path workersJson = Path.of(parser.require("workers-json"));
        List<String> requestedTempRoles = parser.getCsvList("roles", "");
        String runId = parser.get("run-id", RunArtifacts.newRunId());
        Path runsRoot = Path.of(parser.get("runs-dir", RunArtifacts.DEFAULT_RUNS_ROOT.toString()));
        Path outDir = RunArtifacts.runDir(runsRoot, runId);

        Map<String, Object> config = RunArtifacts.readJsonMap(workersJson);
        if (config == null) {
            throw new IllegalArgumentException("Could not read workers JSON file: " + workersJson);
        }

        DevopsHttp http = new DevopsHttp();
        List<Map<String, Object>> operations = new ArrayList<>();

        for (Map<String, Object> w : asMapList(config.get("ingest"))) {
            int bookId = intVal(w.get("book_id"), 1);
            operations.add(executeOp(http, w, "ingest", "POST", "/ingest/" + bookId + "?wait=true", null));
        }
        for (Map<String, Object> w : asMapList(config.get("index"))) {
            int bookId = intVal(w.get("book_id"), 1);
            operations.add(executeOp(http, w, "index", "POST", "/internal/index/update/" + bookId, null));
        }
        for (Map<String, Object> w : asMapList(config.get("search"))) {
            String q = String.valueOf(w.getOrDefault("query", "commonterm"));
            operations.add(executeOp(http, w, "search", "GET", "/search?q=" + DevopsHttp.encodeParam(q), null));
        }

        Map<String, Object> roleChangeEvidence = new LinkedHashMap<>();
        Object roleWorkerObj = config.get("role_worker");
        if (roleWorkerObj instanceof Map<?, ?> rw) {
            String baseUrl = DevopsHttp.stripTrailingSlash(String.valueOf(rw.get("base_url")));
            DevopsHttp.Response beforeResp = http.get(baseUrl + "/internal/roles", Duration.ofSeconds(10));
            if (!beforeResp.is2xx() || beforeResp.bodyAsMap() == null
                    || !(beforeResp.bodyAsMap().get("active") instanceof List<?> activeList)) {
                throw new IllegalStateException("Could not read current roles from " + baseUrl
                        + "/internal/roles: HTTP " + beforeResp.status() + " " + beforeResp.error());
            }
            List<String> originalRoles = activeList.stream().map(String::valueOf).toList();
            List<String> tempRoles = resolveTemporaryRoles(originalRoles, requestedTempRoles);

            DevopsHttp.Response applyResp;
            DevopsHttp.Response verifyResp;
            DevopsHttp.Response restoreResp = null;
            try {
                applyResp = http.post(baseUrl + "/internal/roles", Map.of("roles", tempRoles), Duration.ofSeconds(10));
                verifyResp = http.get(baseUrl + "/internal/roles", Duration.ofSeconds(10));
            } finally {
                restoreResp = http.post(baseUrl + "/internal/roles", Map.of("roles", originalRoles), Duration.ofSeconds(10));
            }

            roleChangeEvidence.put("target", baseUrl);
            roleChangeEvidence.put("original_roles", originalRoles);
            roleChangeEvidence.put("temporary_roles", tempRoles);
            roleChangeEvidence.put("apply_http_status", applyResp.status());
            roleChangeEvidence.put("verified_roles", verifyResp.bodyAsMap() != null ? verifyResp.bodyAsMap().get("active") : null);
            roleChangeEvidence.put("restore_http_status", restoreResp != null ? restoreResp.status() : null);
        }

        Map<String, Object> root = new LinkedHashMap<>();
        root.put("run_id", runId);
        root.put("timestamp", RunArtifacts.utcNow());
        root.put("operations", operations);
        root.put("role_change", roleChangeEvidence);

        RunArtifacts.writeJson(outDir.resolve("worker-matrix.json"), root);
        RunArtifacts.writeCsv(outDir.resolve("worker-matrix.csv"), List.of(
                "timestamp", "task", "target", "request_id", "task_id", "http_status",
                "worker_id", "node_host", "served_version", "latency_ms", "error"), operations);

        StringBuilder md = new StringBuilder("# Worker attribution and role-change evidence — " + runId + "\n\n");
        md.append("| Task | Target | HTTP | Worker ID | Node host | Served version | Request ID | Task ID |\n");
        md.append("|---|---|---:|---|---|---|---|---|\n");
        for (Map<String, Object> op : operations) {
            md.append(String.format("| %s | %s | %s | %s | %s | %s | %s | %s |\n",
                    op.get("task"), op.get("target"), op.get("http_status"), op.get("worker_id"),
                    op.get("node_host"), op.get("served_version"), op.get("request_id"), op.get("task_id")));
        }
        Files.writeString(outDir.resolve("worker-matrix.md"), md.toString(), StandardCharsets.UTF_8);

        System.out.println(outDir.toAbsolutePath());
        return 0;
    }

    static List<String> resolveTemporaryRoles(List<String> originalRoles, List<String> requestedTempRoles) {
        Set<String> originalSet = normalizeRoles(originalRoles);
        Set<String> requestedSet = normalizeRoles(requestedTempRoles);
        if (!requestedSet.isEmpty()) {
            if (requestedSet.equals(originalSet)) {
                throw new IllegalArgumentException(
                        "Requested temporary --roles " + requestedSet + " matches current active roles " + originalSet
                                + "; choose a different role set to verify an actual live role transition");
            }
            return List.copyOf(requestedSet);
        }
        return originalSet.contains("search") ? List.of("crawl", "index") : List.of("search");
    }

    private static Set<String> normalizeRoles(List<String> raw) {
        Set<String> out = new LinkedHashSet<>();
        if (raw == null) return out;
        for (String r : raw) {
            if (r != null && !r.isBlank()) {
                out.add(r.trim().toLowerCase(Locale.ROOT));
            }
        }
        return out;
    }

    private static Map<String, Object> executeOp(DevopsHttp http, Map<String, Object> worker, String task,
                                                 String method, String path, Object payload) {
        String baseUrl = DevopsHttp.stripTrailingSlash(String.valueOf(worker.get("base_url")));
        int timeoutSec = intVal(worker.get("timeout"), 60);
        String reqId = "matrix-" + RunArtifacts.newRunId();
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("X-Request-Id", reqId);
        if ("search".equals(task)) {
            headers.put("X-Trace", "1");
        }
        DevopsHttp.Response resp = http.request(method, baseUrl + path, payload,
                headers, Duration.ofSeconds(timeoutSec));
        Map<String, Object> body = resp.bodyAsMap();
        String taskId = body != null && body.get("task_id") != null ? String.valueOf(body.get("task_id")) : "";
        String respReqId = resp.header("X-Request-Id");

        Map<String, Object> row = new LinkedHashMap<>();
        row.put("timestamp", RunArtifacts.utcNow());
        row.put("task", task);
        row.put("target", baseUrl);
        row.put("request_id", respReqId.isBlank() ? reqId : respReqId);
        row.put("task_id", taskId);
        row.put("http_status", resp.status());
        row.put("worker_id", resp.header("X-Worker-Id"));
        row.put("node_host", resp.header("X-Node-Host"));
        row.put("served_version", resp.header("X-Served-Version"));
        row.put("latency_ms", Math.round(resp.latencyMs() * 1000.0) / 1000.0);
        row.put("error", resp.error());
        return row;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> asMapList(Object obj) {
        if (!(obj instanceof List<?> list)) return List.of();
        List<Map<String, Object>> out = new ArrayList<>();
        for (Object item : list) {
            if (item instanceof Map<?, ?> m) out.add((Map<String, Object>) m);
        }
        return out;
    }

    private static int intVal(Object obj, int def) {
        if (obj instanceof Number n) return n.intValue();
        try {
            return obj == null ? def : Integer.parseInt(String.valueOf(obj));
        } catch (NumberFormatException e) {
            return def;
        }
    }
}
