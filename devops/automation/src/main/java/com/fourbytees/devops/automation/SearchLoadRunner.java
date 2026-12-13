package com.fourbytees.devops.automation;

import com.fourbytees.devops.monitor.DevopsHttp;
import com.fourbytees.devops.monitor.RunArtifacts;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Executes sustained concurrent HTTP search windows with time-based concurrent warm-up
 * and multi-repetition aggregation (mean, sample stddev, and 95% confidence interval).
 */
final class SearchLoadRunner {
    record WindowResult(Map<String, Object> summary, List<Map<String, Object>> observations) {}

    private final DevopsHttp http;

    SearchLoadRunner(DevopsHttp http) {
        this.http = http;
    }

    WindowResult runWindow(String gatewayUrl, int concurrency, int durationSeconds, int warmupSeconds,
                           String query, String runId, int repetition) throws Exception {
        return runWindow(gatewayUrl, concurrency, durationSeconds, warmupSeconds, List.of(query), runId, repetition);
    }

    WindowResult runWindow(String gatewayUrl, int concurrency, int durationSeconds, int warmupSeconds,
                           List<String> queries, String runId, int repetition) throws Exception {
        if (queries == null || queries.isEmpty()) {
            throw new IllegalArgumentException("At least one search query is required");
        }
        List<String> normalizedQueries = queries.stream()
                .filter(q -> q != null && !q.isBlank())
                .map(String::trim)
                .toList();
        if (normalizedQueries.isEmpty()) {
            throw new IllegalArgumentException("At least one non-blank search query is required");
        }
        String baseUrl = DevopsHttp.stripTrailingSlash(gatewayUrl);
        List<String> searchUrls = normalizedQueries.stream()
                .map(q -> baseUrl + "/search?q=" + DevopsHttp.encodeParam(q))
                .toList();

        int warmupRequests = 0;
        int warmupErrors = 0;
        if (warmupSeconds > 0) {
            List<Map<String, Object>> warmupObs = executeConcurrentLoop(
                    normalizedQueries, searchUrls, concurrency, warmupSeconds, runId, repetition, false);
            warmupRequests = warmupObs.size();
            for (Map<String, Object> row : warmupObs) {
                if (!Integer.valueOf(200).equals(row.get("http_status"))) {
                    warmupErrors++;
                }
            }
        }

        long startedNanos = System.nanoTime();
        List<Map<String, Object>> observations = executeConcurrentLoop(
                normalizedQueries, searchUrls, concurrency, durationSeconds, runId, repetition, true);
        double elapsedSeconds = Math.max(0.001, (System.nanoTime() - startedNanos) / 1_000_000_000.0);

        List<Double> latencies = new ArrayList<>(observations.size());
        int errors = 0;
        for (Map<String, Object> obs : observations) {
            Object lat = obs.get("latency_ms");
            if (lat instanceof Number n) {
                latencies.add(n.doubleValue());
            }
            if (!Integer.valueOf(200).equals(obs.get("http_status"))) {
                errors++;
            }
        }

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("timestamp", RunArtifacts.utcNow());
        summary.put("run_id", runId);
        summary.put("repetition", repetition);
        summary.put("concurrency", concurrency);
        summary.put("query_count", normalizedQueries.size());
        summary.put("duration_seconds", StatsCalculator.round3(elapsedSeconds));
        summary.put("warmup_seconds", warmupSeconds);
        summary.put("warmup_requests", warmupRequests);
        summary.put("warmup_errors", warmupErrors);
        summary.put("requests", observations.size());
        summary.put("requests_per_second", StatsCalculator.round3(observations.size() / elapsedSeconds));
        summary.put("mean_ms", StatsCalculator.round3(StatsCalculator.mean(latencies)));
        summary.put("p50_ms", StatsCalculator.round3(StatsCalculator.percentile(latencies, 0.50)));
        summary.put("p95_ms", StatsCalculator.round3(StatsCalculator.percentile(latencies, 0.95)));
        summary.put("p99_ms", StatsCalculator.round3(StatsCalculator.percentile(latencies, 0.99)));
        summary.put("max_ms", StatsCalculator.round3(StatsCalculator.max(latencies)));
        summary.put("errors", errors);
        return new WindowResult(summary, observations);
    }

    static List<Map<String, Object>> aggregateByConcurrency(String runId, List<Map<String, Object>> summaries) {
        Map<Integer, List<Map<String, Object>>> grouped = new java.util.TreeMap<>();
        for (Map<String, Object> row : summaries) {
            int c = ((Number) row.get("concurrency")).intValue();
            grouped.computeIfAbsent(c, k -> new ArrayList<>()).add(row);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<Integer, List<Map<String, Object>>> entry : grouped.entrySet()) {
            int concurrency = entry.getKey();
            List<Map<String, Object>> reps = entry.getValue();
            List<Double> rps = reps.stream().map(r -> ((Number) r.get("requests_per_second")).doubleValue()).toList();
            List<Double> meanMs = reps.stream().map(r -> ((Number) r.get("mean_ms")).doubleValue()).toList();
            List<Double> p95Ms = reps.stream().map(r -> ((Number) r.get("p95_ms")).doubleValue()).toList();
            List<Double> p99Ms = reps.stream().map(r -> ((Number) r.get("p99_ms")).doubleValue()).toList();
            int totalErrors = reps.stream().mapToInt(r -> ((Number) r.get("errors")).intValue()).sum();

            Map<String, Object> agg = new LinkedHashMap<>();
            agg.put("run_id", runId);
            agg.put("concurrency", concurrency);
            agg.put("repetitions", reps.size());
            agg.put("rps_mean", StatsCalculator.round3(StatsCalculator.mean(rps)));
            agg.put("rps_stddev", StatsCalculator.round3(StatsCalculator.sampleStdDev(rps)));
            agg.put("rps_ci95", StatsCalculator.round3(StatsCalculator.ci95HalfWidth(rps)));
            agg.put("mean_ms", StatsCalculator.round3(StatsCalculator.mean(meanMs)));
            agg.put("mean_ms_ci95", StatsCalculator.round3(StatsCalculator.ci95HalfWidth(meanMs)));
            agg.put("p95_ms_mean", StatsCalculator.round3(StatsCalculator.mean(p95Ms)));
            agg.put("p95_ms_stddev", StatsCalculator.round3(StatsCalculator.sampleStdDev(p95Ms)));
            agg.put("p95_ms_ci95", StatsCalculator.round3(StatsCalculator.ci95HalfWidth(p95Ms)));
            agg.put("p99_ms_mean", StatsCalculator.round3(StatsCalculator.mean(p99Ms)));
            agg.put("total_errors", totalErrors);
            out.add(agg);
        }
        return out;
    }

    private List<Map<String, Object>> executeConcurrentLoop(List<String> queries, List<String> searchUrls,
                                                            int concurrency, int durationSeconds,
                                                            String runId, int repetition, boolean recordMetadata)
            throws Exception {
        long deadlineNanos = System.nanoTime() + Duration.ofSeconds(durationSeconds).toNanos();
        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        try {
            List<Future<List<Map<String, Object>>>> futures = new ArrayList<>(concurrency);
            int queryCount = searchUrls.size();
            for (int workerIdx = 0; workerIdx < concurrency; workerIdx++) {
                final int threadId = workerIdx;
                futures.add(pool.submit(() -> {
                    List<Map<String, Object>> own = new ArrayList<>();
                    long iteration = 0L;
                    while (System.nanoTime() < deadlineNanos) {
                        int qIdx = (int) ((threadId + iteration++) % queryCount);
                        DevopsHttp.Response resp = http.get(searchUrls.get(qIdx), Duration.ofSeconds(10));
                        Map<String, Object> row = new LinkedHashMap<>();
                        if (recordMetadata) {
                            row.put("timestamp", RunArtifacts.utcNow());
                            row.put("run_id", runId);
                            row.put("repetition", repetition);
                            row.put("concurrency", concurrency);
                            row.put("worker_thread", threadId);
                            row.put("query", queries.get(qIdx));
                        }
                        row.put("http_status", resp.status());
                        row.put("latency_ms", StatsCalculator.round3(resp.latencyMs()));
                        if (recordMetadata) {
                            row.put("worker_id", resp.header("X-Worker-Id"));
                            row.put("node_host", resp.header("X-Node-Host"));
                            row.put("served_version", resp.header("X-Served-Version"));
                            row.put("error", resp.error());
                        }
                        own.add(row);
                    }
                    return own;
                }));
            }
            List<Map<String, Object>> all = new ArrayList<>();
            for (Future<List<Map<String, Object>>> f : futures) {
                all.addAll(f.get());
            }
            return all;
        } finally {
            pool.shutdownNow();
        }
    }
}
