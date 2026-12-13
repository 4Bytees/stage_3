package com.fourbytees.devops.automation;

import com.fourbytees.devops.monitor.ArgParser;
import com.fourbytees.devops.monitor.DevopsHttp;
import com.fourbytees.devops.monitor.ResourceSample;
import com.fourbytees.devops.monitor.ResourceSampler;
import com.fourbytees.devops.monitor.RunArtifacts;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Controlled chaos experiment runner supporting simultaneous loss of 1, 2, or 3 Docker containers
 * (stopped and restarted in parallel via {@link CompletableFuture}), continuous search/ingest/index traffic,
 * cluster diagnostics capture, concurrent resource telemetry, and strictly separated availability vs.
 * reconciled data-integrity reports.
 */
public final class ChaosCommand {
    private ChaosCommand() {}

    public static int run(String[] args) throws Exception {
        ArgParser parser = ArgParser.parse(args, Set.of("confirm-disruption"));
        if (parser.isHelpRequested()) {
            System.out.println("Usage: java -jar devops-automation.jar chaos [options] --confirm-disruption");
            System.out.println("Required:");
            System.out.println("  --gateway-url <url>             Public Nginx gateway base URL");
            System.out.println("  --ingest-url <url>              Crawl worker base URL");
            System.out.println("  --index-url <url>               Index worker base URL");
            System.out.println("  --containers <c1[,c2[,c3]]>     1, 2, or 3 Docker containers to stop simultaneously");
            System.out.println("  --confirm-disruption            Explicit safety confirmation flag");
            System.out.println("Optional:");
            System.out.println("  --design <design-a|design-b>    Design label (default: unknown)");
            System.out.println("  --scaling-configuration <cfg>   Scaling config label (default: unspecified)");
            System.out.println("  --declared-tolerance-nodes <n>  Declared fault-tolerance node budget (default: 1);");
            System.out.println("                                  stopping > n containers is explicitly marked limit_test=true");
            System.out.println("  --ready-urls <csv>              Worker base URLs polled for /ready during chaos");
            System.out.println("  --diagnostics-urls <csv>        Worker URLs snapshotted for /internal/diagnostics/cluster");
            System.out.println("  --telemetry-containers <csv>    Containers sampled for CPU/memory (default: --containers)");
            System.out.println("  --remote-docker-urls <csv>      Optional remote Docker Engine HTTP URLs");
            System.out.println("  --warmup-seconds <n>            Warm-up phase seconds (default: 10)");
            System.out.println("  --failure-seconds <n>           Unavailable window seconds (default: 20)");
            System.out.println("  --recovery-seconds <n>          Recovery window seconds (default: 25)");
            System.out.println("  --interval-seconds <sec>        Traffic probe interval in seconds (default: 0.25)");
            System.out.println("  --book-id-start <n>             Starting deterministic book ID (default: 200000)");
            System.out.println("  --max-ingest-books <n>          Max books attempted during chaos (default: 15)");
            System.out.println("  --max-index-updates <n>         Max index update attempts during chaos (default: 100)");
            System.out.println("  --run-id <id>                   Run identifier (default: UTC timestamp)");
            System.out.println("  --runs-dir <path>               Output root directory (default: results/runs)");
            return 0;
        }
        String gatewayUrl = DevopsHttp.stripTrailingSlash(parser.require("gateway-url"));
        String ingestUrl = DevopsHttp.stripTrailingSlash(parser.require("ingest-url"));
        String indexUrl = DevopsHttp.stripTrailingSlash(parser.require("index-url"));
        List<String> containers = parser.getCsvList("containers", "");
        String design = parser.get("design", "unknown");
        String scaling = parser.get("scaling-configuration", "unspecified");
        List<String> readyUrls = parser.getCsvList("ready-urls", "").stream()
                .map(DevopsHttp::stripTrailingSlash).toList();
        List<String> diagnosticUrls = parser.getCsvList("diagnostics-urls", "").stream()
                .map(DevopsHttp::stripTrailingSlash).toList();
        if (diagnosticUrls.isEmpty()) {
            diagnosticUrls = List.of(ingestUrl, indexUrl);
        }
        List<String> telemetryContainers = parser.getCsvList("telemetry-containers", "");
        if (telemetryContainers.isEmpty()) {
            telemetryContainers = containers;
        }
        List<String> remoteDockerUrls = parser.getCsvList("remote-docker-urls", "");

        if (!parser.flag("confirm-disruption")) {
            throw new IllegalArgumentException("Pass --confirm-disruption to authorize stopping the named containers");
        }
        if (containers.isEmpty() || containers.size() > 3) {
            throw new IllegalArgumentException("Provide 1, 2, or 3 container names in --containers");
        }

        int warmupSeconds = parser.getInt("warmup-seconds", 10);
        int failureSeconds = parser.getInt("failure-seconds", 20);
        int recoverySeconds = parser.getInt("recovery-seconds", 25);
        int declaredToleranceNodes = Math.max(0, parser.getInt("declared-tolerance-nodes", 1));
        boolean limitTest = containers.size() > declaredToleranceNodes;
        long intervalMs = Math.max(50L, Math.round(parser.getDouble("interval-seconds", 0.25) * 1000.0));
        int bookIdStart = parser.getInt("book-id-start", 200_000);
        int maxIngestBooks = parser.getInt("max-ingest-books", 15);
        int maxIndexUpdates = parser.getInt("max-index-updates", 100);
        String runId = parser.get("run-id", RunArtifacts.newRunId());
        Path runsRoot = Path.of(parser.get("runs-dir", RunArtifacts.DEFAULT_RUNS_ROOT.toString()));

        Path outDir = RunArtifacts.runDir(runsRoot, runId);
        DevopsHttp http = new DevopsHttp();
        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicReference<String> phase = new AtomicReference<>("warmup");
        List<Map<String, Object>> observations = Collections.synchronizedList(new ArrayList<>());
        Set<Integer> attemptedIds = Collections.synchronizedSet(new TreeSet<>());
        Set<Integer> ingestedIds = Collections.synchronizedSet(new TreeSet<>());
        Set<Integer> indexedIds = Collections.synchronizedSet(new TreeSet<>());
        AtomicInteger nextBookId = new AtomicInteger(bookIdStart);
        AtomicInteger indexAttempts = new AtomicInteger(0);

        Map<String, Object> clusterDiagnostics = new LinkedHashMap<>();
        List<ResourceSample> resourceSamples;

        Thread searchThread = new Thread(() -> runSearchLoop(
                http, gatewayUrl, readyUrls, stop, phase, observations, intervalMs), "chaos-search");
        Thread ingestThread = new Thread(() -> runIngestLoop(
                http, ingestUrl, stop, phase, observations, attemptedIds, ingestedIds, nextBookId, maxIngestBooks, intervalMs),
                "chaos-ingest");
        Thread indexThread = new Thread(() -> runIndexLoop(
                http, ingestUrl, indexUrl, stop, phase, observations, attemptedIds, ingestedIds, indexedIds,
                indexAttempts, maxIndexUpdates, intervalMs), "chaos-index");

        List<String> stoppedContainers = Collections.synchronizedList(new ArrayList<>());
        double unavailableDurationSec = 0.0;
        double recoveryDurationSec = 0.0;

        http.waitForGatewaySearch(gatewayUrl, "commonterm", Duration.ofSeconds(20), 1_000L);

        try (ResourceSampler sampler = new ResourceSampler(
                telemetryContainers, remoteDockerUrls, runId, design, scaling, 1_000L)) {
            sampler.setPhase("warmup");
            sampler.start();
            clusterDiagnostics.put("before", captureClusterDiagnostics(http, diagnosticUrls));

            searchThread.start();
            ingestThread.start();
            indexThread.start();

            Thread.sleep(warmupSeconds * 1000L);

            phase.set("unavailable_window");
            sampler.setPhase("unavailable_window");
            long unavailStart = System.nanoTime();
            dockerStopParallelTracked(containers, stoppedContainers);
            clusterDiagnostics.put("during", captureClusterDiagnostics(http, diagnosticUrls));
            Thread.sleep(failureSeconds * 1000L);
            unavailableDurationSec = (System.nanoTime() - unavailStart) / 1_000_000_000.0;

            phase.set("recovery");
            sampler.setPhase("recovery");
            long recStart = System.nanoTime();
            List<String> toRestart;
            synchronized (stoppedContainers) {
                toRestart = new ArrayList<>(stoppedContainers);
            }
            dockerActionParallel("start", toRestart);
            stoppedContainers.clear();
            Thread.sleep(recoverySeconds * 1000L);
            recoveryDurationSec = (System.nanoTime() - recStart) / 1_000_000_000.0;

            phase.set("reconciliation");
            sampler.setPhase("reconciliation");
            stop.set(true);
            searchThread.join(10_000L);
            ingestThread.join(15_000L);
            indexThread.join(15_000L);
            if (searchThread.isAlive()) searchThread.interrupt();
            if (ingestThread.isAlive()) ingestThread.interrupt();
            if (indexThread.isAlive()) indexThread.interrupt();
            clusterDiagnostics.put("after", captureClusterDiagnostics(http, diagnosticUrls));
            sampler.stop();
            resourceSamples = sampler.samples();
        } finally {
            stop.set(true);
            List<String> remaining;
            synchronized (stoppedContainers) {
                remaining = new ArrayList<>(stoppedContainers);
            }
            if (!remaining.isEmpty()) {
                dockerActionParallel("start", remaining);
                stoppedContainers.clear();
            }
        }

        List<Map<String, Object>> obsSnapshot;
        synchronized (observations) {
            obsSnapshot = new ArrayList<>(observations);
        }

        List<Map<String, Object>> integrityRows = reconcileIntegrity(
                http, gatewayUrl, ingestUrl, attemptedIds, ingestedIds, indexedIds);
        List<Map<String, Object>> availabilityRows = summarizeAvailability(
                runId, design, scaling, containers.size(), declaredToleranceNodes, limitTest,
                obsSnapshot, unavailableDurationSec, recoveryDurationSec);
        List<Map<String, Object>> resourceRows = resourceSamples.stream().map(ResourceSample::toRow).toList();

        Map<String, Object> root = new LinkedHashMap<>();
        root.put("run_id", runId);
        root.put("design", design);
        root.put("scaling_configuration", scaling);
        root.put("environment", EnvironmentMetadata.capture());
        root.put("containers", containers);
        root.put("stopped_nodes", containers.size());
        root.put("declared_tolerance_nodes", declaredToleranceNodes);
        root.put("limit_test", limitTest);
        root.put("unavailable_duration_seconds", StatsCalculator.round3(unavailableDurationSec));
        root.put("recovery_duration_seconds", StatsCalculator.round3(recoveryDurationSec));
        root.put("availability", availabilityRows);
        root.put("integrity", integrityRows);
        root.put("observations", obsSnapshot);
        root.put("cluster_diagnostics", clusterDiagnostics);
        root.put("resource_samples", resourceRows);

        RunArtifacts.writeJson(outDir.resolve("chaos.json"), root);
        RunArtifacts.writeJson(outDir.resolve("chaos-cluster-diagnostics.json"), clusterDiagnostics);
        RunArtifacts.writeCsv(outDir.resolve("chaos-traffic.csv"), List.of(
                "timestamp", "phase", "operation", "book_id", "http_status", "latency_ms",
                "worker_id", "node_host", "error"), obsSnapshot);
        RunArtifacts.writeCsv(outDir.resolve("chaos-availability.csv"), List.of(
                "run_id", "design", "scaling_configuration", "stopped_nodes", "declared_tolerance_nodes", "limit_test",
                "phase", "search_samples", "http_200", "http_5xx_or_timeout", "other_status",
                "ingest_errors", "index_errors", "mean_latency_ms", "p95_latency_ms", "max_latency_ms",
                "unavailable_duration_seconds", "recovery_duration_seconds"), availabilityRows);
        RunArtifacts.writeCsv(outDir.resolve("chaos-integrity.csv"), List.of(
                "book_id", "ingested", "published", "indexed", "found_after_recovery",
                "in_flight_or_pending", "confirmed_lost", "duplicate_result_ids", "http_status", "ingest_status"),
                integrityRows);
        RunArtifacts.writeCsv(outDir.resolve("resources.csv"), ResourceSample.CSV_COLUMNS, resourceRows);
        writeChaosMarkdown(outDir.resolve("chaos.md"), runId, design, scaling, containers,
                declaredToleranceNodes, limitTest, availabilityRows, integrityRows);

        System.out.println(outDir.toAbsolutePath());
        return 0;
    }

    static void dockerStopParallelTracked(List<String> containers, List<String> stoppedTracker) throws Exception {
        List<CompletableFuture<Void>> futures = containers.stream()
                .map(container -> CompletableFuture.runAsync(() -> {
                    runDockerAction("stop", container);
                    stoppedTracker.add(container);
                }))
                .toList();
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(60, TimeUnit.SECONDS);
    }

    static void dockerActionParallel(String action, List<String> containers) throws Exception {
        List<CompletableFuture<Void>> futures = containers.stream()
                .map(container -> CompletableFuture.runAsync(() -> runDockerAction(action, container)))
                .toList();
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(60, TimeUnit.SECONDS);
    }

    private static void runDockerAction(String action, String container) {
        try {
            Process proc = new ProcessBuilder("docker", action, container).redirectErrorStream(true).start();
            String output = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            if (!proc.waitFor(45, TimeUnit.SECONDS)) {
                proc.destroyForcibly();
                throw new IllegalStateException("docker " + action + " timed out for " + container);
            }
            if (proc.exitValue() != 0) {
                throw new IllegalStateException("docker " + action + " failed for " + container + ": " + output);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted during docker " + action + " " + container, e);
        } catch (Exception e) {
            if (e instanceof RuntimeException re) throw re;
            throw new IllegalStateException("docker " + action + " error for " + container, e);
        }
    }

    private static void runSearchLoop(DevopsHttp http, String gatewayUrl, List<String> readyUrls,
                                      AtomicBoolean stop, AtomicReference<String> phase,
                                      List<Map<String, Object>> obs, long intervalMs) {
        String searchUrl = gatewayUrl + "/search?q=commonterm";
        while (!stop.get()) {
            DevopsHttp.Response res = http.get(searchUrl, Duration.ofSeconds(5));
            obs.add(observation(phase.get(), "search", null, res));
            for (String readyUrl : readyUrls) {
                DevopsHttp.Response r = http.get(readyUrl + "/ready", Duration.ofSeconds(5));
                obs.add(observation(phase.get(), "readiness", null, r));
            }
            sleepQuietly(intervalMs);
        }
    }

    private static void runIngestLoop(DevopsHttp http, String ingestUrl, AtomicBoolean stop,
                                      AtomicReference<String> phase, List<Map<String, Object>> obs,
                                      Set<Integer> attempted, Set<Integer> ingested,
                                      AtomicInteger nextId, int maxBooks, long intervalMs) {
        while (!stop.get()) {
            if (attempted.size() >= maxBooks) {
                sleepQuietly(intervalMs);
                continue;
            }
            int bookId = nextId.getAndIncrement();
            attempted.add(bookId);
            DevopsHttp.Response res = http.post(ingestUrl + "/ingest/" + bookId, null, Duration.ofSeconds(10));
            Map<String, Object> body = res.bodyAsMap();
            String st = body != null && body.get("status") != null ? String.valueOf(body.get("status")) : "";
            if (Integer.valueOf(200).equals(res.status()) && ("downloaded".equals(st) || "already_downloaded".equals(st))) {
                ingested.add(bookId);
            }
            obs.add(observation(phase.get(), "ingest", bookId, res));
            sleepQuietly(intervalMs);
        }
    }

    private static void runIndexLoop(DevopsHttp http, String ingestUrl, String indexUrl, AtomicBoolean stop,
                                     AtomicReference<String> phase, List<Map<String, Object>> obs,
                                     Set<Integer> attempted, Set<Integer> ingested, Set<Integer> indexed,
                                     AtomicInteger attempts, int maxUpdates, long intervalMs) {
        while (!stop.get()) {
            if (attempts.get() >= maxUpdates) {
                sleepQuietly(intervalMs);
                continue;
            }
            List<Integer> attSnapshot;
            synchronized (attempted) {
                attSnapshot = new ArrayList<>(attempted);
            }
            for (int bookId : attSnapshot) {
                if (ingested.contains(bookId)) continue;
                DevopsHttp.Response st = http.get(ingestUrl + "/ingest/status/" + bookId, Duration.ofSeconds(5));
                Map<String, Object> body = st.bodyAsMap();
                if (body != null && "available".equals(body.get("status"))) {
                    ingested.add(bookId);
                }
            }
            List<Integer> candidates = new ArrayList<>();
            synchronized (ingested) {
                for (int id : ingested) {
                    if (!indexed.contains(id)) candidates.add(id);
                }
                if (candidates.isEmpty() && !indexed.isEmpty()) {
                    synchronized (indexed) {
                        candidates.addAll(indexed);
                    }
                }
            }
            if (candidates.isEmpty()) {
                sleepQuietly(intervalMs);
                continue;
            }
            int idx = attempts.getAndIncrement();
            int bookId = candidates.get(idx % candidates.size());
            DevopsHttp.Response res = http.post(indexUrl + "/internal/index/update/" + bookId,
                    null, Duration.ofSeconds(15));
            if (Integer.valueOf(200).equals(res.status())) {
                indexed.add(bookId);
            }
            obs.add(observation(phase.get(), "index", bookId, res));
            sleepQuietly(intervalMs);
        }
    }

    private static List<Map<String, Object>> reconcileIntegrity(DevopsHttp http, String gatewayUrl, String ingestUrl,
                                                                Set<Integer> attempted, Set<Integer> ingested,
                                                                Set<Integer> indexed) {
        List<Map<String, Object>> rows = new ArrayList<>();
        List<Integer> allIds;
        synchronized (attempted) {
            allIds = new ArrayList<>(attempted);
        }
        for (int bookId : allIds) {
            DevopsHttp.Response statusResp = http.get(ingestUrl + "/ingest/status/" + bookId, Duration.ofSeconds(8));
            Map<String, Object> statusBody = statusResp.bodyAsMap();
            String ingestStatus = statusBody != null && statusBody.get("status") != null
                    ? String.valueOf(statusBody.get("status")) : "unknown";
            boolean isAvailable = "available".equals(ingestStatus) || ingested.contains(bookId);
            boolean published = statusBody != null && Boolean.TRUE.equals(statusBody.get("published"));
            boolean wasIndexed = indexed.contains(bookId);

            String query = DeterministicCorpusGenerator.uniqueTermFor(bookId);
            DevopsHttp.Response searchResp = http.get(
                    gatewayUrl + "/search?q=" + DevopsHttp.encodeParam(query), Duration.ofSeconds(10));
            List<String> returnedIds = extractResultIds(searchResp);
            boolean found = returnedIds.contains(String.valueOf(bookId));
            boolean duplicates = returnedIds.size() != new LinkedHashSet<>(returnedIds).size();
            boolean inFlightOrPending = ("queued".equals(ingestStatus) || (isAvailable && !wasIndexed && !found));
            boolean confirmedLost = wasIndexed && !found;

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("book_id", bookId);
            row.put("ingested", isAvailable);
            row.put("published", published);
            row.put("indexed", wasIndexed);
            row.put("found_after_recovery", found);
            row.put("in_flight_or_pending", inFlightOrPending);
            row.put("confirmed_lost", confirmedLost);
            row.put("duplicate_result_ids", duplicates);
            row.put("http_status", searchResp.status());
            row.put("ingest_status", ingestStatus);
            rows.add(row);
        }
        return rows;
    }

    static List<Map<String, Object>> summarizeAvailability(String runId, String design, String scaling,
                                                           int stoppedNodes, List<Map<String, Object>> observations,
                                                           double unavailableDurationSec, double recoveryDurationSec) {
        return summarizeAvailability(runId, design, scaling, stoppedNodes, 1, stoppedNodes > 1,
                observations, unavailableDurationSec, recoveryDurationSec);
    }

    static List<Map<String, Object>> summarizeAvailability(String runId, String design, String scaling,
                                                           int stoppedNodes, int declaredToleranceNodes, boolean limitTest,
                                                           List<Map<String, Object>> observations,
                                                           double unavailableDurationSec, double recoveryDurationSec) {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (String phaseName : List.of("warmup", "unavailable_window", "recovery")) {
            List<Map<String, Object>> phaseItems = observations.stream()
                    .filter(o -> phaseName.equals(o.get("phase"))).toList();
            List<Map<String, Object>> searchItems = phaseItems.stream()
                    .filter(o -> "search".equals(o.get("operation"))).toList();
            long http200 = searchItems.stream().filter(o -> Integer.valueOf(200).equals(o.get("http_status"))).count();
            long http5xx = searchItems.stream().filter(o -> {
                Integer st = (Integer) o.get("http_status");
                return st == null || st >= 500;
            }).count();
            long other = searchItems.size() - http200 - http5xx;
            long ingestErrors = phaseItems.stream()
                    .filter(o -> "ingest".equals(o.get("operation")))
                    .filter(o -> {
                        Integer st = (Integer) o.get("http_status");
                        return st == null || (st != 200 && st != 202);
                    }).count();
            long indexErrors = phaseItems.stream()
                    .filter(o -> "index".equals(o.get("operation")))
                    .filter(o -> !Integer.valueOf(200).equals(o.get("http_status"))).count();
            List<Double> latencies = searchItems.stream()
                    .map(o -> o.get("latency_ms"))
                    .filter(Number.class::isInstance)
                    .map(v -> ((Number) v).doubleValue())
                    .toList();

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("run_id", runId);
            row.put("design", design);
            row.put("scaling_configuration", scaling);
            row.put("stopped_nodes", stoppedNodes);
            row.put("declared_tolerance_nodes", declaredToleranceNodes);
            row.put("limit_test", limitTest);
            row.put("phase", phaseName);
            row.put("search_samples", searchItems.size());
            row.put("http_200", http200);
            row.put("http_5xx_or_timeout", http5xx);
            row.put("other_status", other);
            row.put("ingest_errors", ingestErrors);
            row.put("index_errors", indexErrors);
            row.put("mean_latency_ms", StatsCalculator.round3(StatsCalculator.mean(latencies)));
            row.put("p95_latency_ms", StatsCalculator.round3(StatsCalculator.percentile(latencies, 0.95)));
            row.put("max_latency_ms", StatsCalculator.round3(StatsCalculator.max(latencies)));
            row.put("unavailable_duration_seconds", StatsCalculator.round3(unavailableDurationSec));
            row.put("recovery_duration_seconds", StatsCalculator.round3(recoveryDurationSec));
            rows.add(row);
        }
        return rows;
    }

    private static Map<String, Object> captureClusterDiagnostics(DevopsHttp http, List<String> urls) {
        Map<String, Object> snap = new LinkedHashMap<>();
        snap.put("captured_at", RunArtifacts.utcNow());
        List<Map<String, Object>> nodes = new ArrayList<>();
        for (String url : urls) {
            DevopsHttp.Response resp = http.get(url + "/internal/diagnostics/cluster", Duration.ofSeconds(4));
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("url", url);
            item.put("http_status", resp.status());
            item.put("body", resp.jsonBody());
            item.put("error", resp.error());
            nodes.add(item);
        }
        snap.put("nodes", nodes);
        return snap;
    }

    private static List<String> extractResultIds(DevopsHttp.Response resp) {
        Map<String, Object> body = resp == null ? null : resp.bodyAsMap();
        if (body == null || !(body.get("results") instanceof List<?> results)) return List.of();
        List<String> ids = new ArrayList<>();
        for (Object item : results) {
            if (item instanceof Map<?, ?> m) {
                Object id = m.get("book_id") != null ? m.get("book_id") : m.get("id");
                if (id != null) {
                    ids.add(id instanceof Number n ? String.valueOf(n.intValue()) : String.valueOf(id));
                }
            }
        }
        return ids;
    }

    private static Map<String, Object> observation(String phase, String operation, Integer bookId, DevopsHttp.Response resp) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("timestamp", RunArtifacts.utcNow());
        row.put("phase", phase);
        row.put("operation", operation);
        row.put("book_id", bookId);
        row.put("http_status", resp.status());
        row.put("latency_ms", StatsCalculator.round3(resp.latencyMs()));
        row.put("worker_id", resp.header("X-Worker-Id"));
        row.put("node_host", resp.header("X-Node-Host"));
        row.put("error", resp.error());
        return row;
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void writeChaosMarkdown(Path path, String runId, String design, String scaling,
                                           List<String> containers, int declaredToleranceNodes, boolean limitTest,
                                           List<Map<String, Object>> availability,
                                           List<Map<String, Object>> integrity) throws Exception {
        long lost = integrity.stream().filter(r -> Boolean.TRUE.equals(r.get("confirmed_lost"))).count();
        long pending = integrity.stream().filter(r -> Boolean.TRUE.equals(r.get("in_flight_or_pending"))).count();
        long dup = integrity.stream().filter(r -> Boolean.TRUE.equals(r.get("duplicate_result_ids"))).count();
        StringBuilder md = new StringBuilder();
        md.append("# Chaos experiment — ").append(runId).append("\n\n");
        md.append("- Design: `").append(design).append("`, Scaling: `").append(scaling).append("`\n");
        md.append("- Simultaneously stopped containers (").append(containers.size()).append("): `")
                .append(String.join(", ", containers)).append("`\n");
        md.append("- Declared fault-tolerance budget: ").append(declaredToleranceNodes)
                .append(" node(s) — Classification: **")
                .append(limitTest ? "LIMIT TEST (exceeds declared tolerance)" : "Within declared tolerance")
                .append("**\n");
        md.append("- Post-recovery integrity: checked=").append(integrity.size())
                .append(", confirmed_lost=").append(lost)
                .append(", in_flight_or_pending=").append(pending)
                .append(", duplicates=").append(dup).append("\n\n");
        md.append("| Phase | Search reqs | HTTP 200 | 5xx/timeouts | Ingest err | Index err | Mean ms | p95 ms |\n");
        md.append("|---|---:|---:|---:|---:|---:|---:|---:|\n");
        for (Map<String, Object> row : availability) {
            md.append(String.format(Locale.ROOT, "| %s | %s | %s | %s | %s | %s | %.2f | %.2f |\n",
                    row.get("phase"), row.get("search_samples"), row.get("http_200"),
                    row.get("http_5xx_or_timeout"), row.get("ingest_errors"), row.get("index_errors"),
                    ((Number) row.get("mean_latency_ms")).doubleValue(),
                    ((Number) row.get("p95_latency_ms")).doubleValue()));
        }
        Files.writeString(path, md.toString(), StandardCharsets.UTF_8);
    }
}
