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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Deterministic comparative benchmark suite addressing all three Stage 3 methodological priorities:
 * <ol>
 *   <li>Growing index tiers + fixed-size incremental update batch with real postings and real index size</li>
 *   <li>Clean per-document freshness measurement, search-equivalence verification, and environment metadata</li>
 *   <li>Sustained search windows (no 30s cap), concurrent time-based warm-up, multi-repetition 95% CI,
 *       and concurrent resource telemetry across every phase (ingestion, indexing, incremental, search)</li>
 * </ol>
 */
public final class BenchmarkCommand {
    private static final Set<String> VALID_DESIGNS = Set.of("design-a", "design-b");
    private static final Set<String> VALID_SCALING = Set.of("baseline-2n", "3n", "4n", "process-scaling");

    private BenchmarkCommand() {}

    public static int run(String[] args) throws Exception {
        ArgParser parser = ArgParser.parse(args, Set.of());
        if (parser.isHelpRequested()) {
            System.out.println("Usage: java -jar devops-automation.jar benchmark [options]");
            System.out.println("Required:");
            System.out.println("  --design <design-a|design-b>");
            System.out.println("  --scaling-configuration <baseline-2n|3n|4n|process-scaling>");
            System.out.println("  --ingest-url <url>             Crawl worker base URL");
            System.out.println("  --index-url <url>              Index worker base URL");
            System.out.println("  --gateway-url <url>            Public Nginx gateway base URL");
            System.out.println("Optional:");
            System.out.println("  --batch-sizes <csv>            Cumulative corpus growth tiers (default: 25,100,250,500)");
            System.out.println("  --incremental-batch-size <n>   Fixed incremental update batch per tier (default: 20)");
            System.out.println("  --freshness-probes <n>         Per-document freshness probe count (default: 5)");
            System.out.println("  --book-id-start <n>            Starting deterministic book ID (default: 100000)");
            System.out.println("  --words-per-book <n>           Words per synthetic book (default: 400)");
            System.out.println("  --vocab-size <n>               Vocabulary size (default: 2000)");
            System.out.println("  --seed <long>                  Deterministic PRNG seed (default: 42)");
            System.out.println("  --concurrency <csv>            Search client concurrency levels (default: 1,8,16)");
            System.out.println("  --warmup-seconds <n>           Concurrent time-based warm-up seconds (default: 10)");
            System.out.println("  --duration-seconds <n>         Sustained search window duration seconds (default: 60)");
            System.out.println("  --repetitions <n>              Repetitions per concurrency level for 95% CI (default: 3)");
            System.out.println("  --search-queries <csv>         Comma-separated query terms rotated across windows (default: varied deterministic set)");
            System.out.println("  --search-query <term>          Single query term override (backward-compatible alias)");
            System.out.println("  --freshness-timeout-seconds <n> Max freshness wait per probe (default: 120)");
            System.out.println("  --containers <csv>             Local Docker container names for resource sampling");
            System.out.println("  --host-label <label>           Optional physical host label (writes resources-<label>.csv)");
            System.out.println("  --remote-docker-urls <csv>     Optional remote Docker Engine HTTP URLs");
            System.out.println("  --resource-interval-ms <ms>    Resource polling interval in ms (default: 1000)");
            System.out.println("  --run-id <id>                  Run identifier (default: UTC timestamp)");
            System.out.println("  --runs-dir <path>              Output root directory (default: results/runs)");
            return 0;
        }
        String ingestUrl = DevopsHttp.stripTrailingSlash(parser.require("ingest-url"));
        String indexUrl = DevopsHttp.stripTrailingSlash(parser.require("index-url"));
        String gatewayUrl = DevopsHttp.stripTrailingSlash(parser.require("gateway-url"));
        String design = parser.require("design");
        String scaling = parser.require("scaling-configuration");
        if (!VALID_DESIGNS.contains(design)) {
            throw new IllegalArgumentException("--design must be one of " + VALID_DESIGNS);
        }
        if (!VALID_SCALING.contains(scaling)) {
            throw new IllegalArgumentException("--scaling-configuration must be one of " + VALID_SCALING);
        }

        List<Integer> tiers = new ArrayList<>(new TreeSet<>(parser.getIntList("batch-sizes", "25,100,250,500")));
        int incrementalBatchSize = parser.getInt("incremental-batch-size", 20);
        int freshnessProbes = Math.max(1, parser.getInt("freshness-probes", 5));
        int bookIdStart = parser.getInt("book-id-start", 100_000);
        int wordsPerBook = parser.getInt("words-per-book", DeterministicCorpusGenerator.DEFAULT_WORDS_PER_BOOK);
        int vocabSize = parser.getInt("vocab-size", DeterministicCorpusGenerator.DEFAULT_VOCAB_SIZE);
        long seed = parser.getLong("seed", DeterministicCorpusGenerator.DEFAULT_SEED);
        List<Integer> concurrencies = parser.getIntList("concurrency", "1,8,16");
        int durationSeconds = parser.getInt("duration-seconds", 60);
        int warmupSeconds = parser.getInt("warmup-seconds", 10);
        int repetitions = parser.getInt("repetitions", 3);
        int freshnessTimeoutSeconds = parser.getInt("freshness-timeout-seconds", 120);
        List<String> containers = parser.getCsvList("containers", "");
        String hostLabel = parser.get("host-label", "");
        List<String> remoteDockerUrls = parser.getCsvList("remote-docker-urls", "");
        long sampleIntervalMs = parser.getLong("resource-interval-ms", 1_000L);
        String runId = parser.get("run-id", RunArtifacts.newRunId());
        Path runsRoot = Path.of(parser.get("runs-dir", RunArtifacts.DEFAULT_RUNS_ROOT.toString()));

        if (tiers.isEmpty() || tiers.stream().anyMatch(v -> v < 1)
                || concurrencies.isEmpty() || concurrencies.stream().anyMatch(v -> v < 1)
                || incrementalBatchSize < 1 || durationSeconds < 1 || warmupSeconds < 0 || repetitions < 1) {
            throw new IllegalArgumentException("Tiers, incremental batch, concurrency, duration, and repetitions must be positive");
        }

        Path outDir = RunArtifacts.runDir(runsRoot, runId);
        DevopsHttp http = new DevopsHttp();
        DeterministicCorpusGenerator corpus = new DeterministicCorpusGenerator(wordsPerBook, vocabSize, seed);
        List<String> searchQueries = resolveSearchQueries(parser, corpus);
        SearchLoadRunner loadRunner = new SearchLoadRunner(http);

        List<Map<String, Object>> ingestionRows = new ArrayList<>();
        List<Map<String, Object>> incrementalRows = new ArrayList<>();
        List<Map<String, Object>> freshnessRows = new ArrayList<>();
        List<Map<String, Object>> searchSummaries = new ArrayList<>();
        List<Map<String, Object>> searchObservations = new ArrayList<>();
        List<Map<String, Object>> searchAggregated;
        List<ResourceSample> resourceSamples;
        Map<String, Object> equivalenceCheck = new LinkedHashMap<>();
        Map<String, Object> expectedQueryResults = new LinkedHashMap<>();

        try (ResourceSampler sampler = new ResourceSampler(
                containers, remoteDockerUrls, runId, design, scaling, sampleIntervalMs, hostLabel)) {
            sampler.setPhase("ingestion");
            sampler.start();

            int indexedSoFar = 0;
            int maxTier = Collections.max(tiers);
            int incrementalCursor = bookIdStart + maxTier + 10_000;
            int freshnessCursor = bookIdStart + maxTier + 50_000;
            int totalBooksInIndex = 0;

            for (int targetSize : tiers) {
                if (targetSize <= indexedSoFar) continue;
                List<Integer> newIds = range(bookIdStart + indexedSoFar, bookIdStart + targetSize);

                sampler.setPhase("ingestion");
                double ingestElapsed = ingestSequentially(http, ingestUrl, newIds);

                sampler.setPhase("indexing");
                long realPostings = countRealPostings(corpus, newIds);
                double indexElapsed = indexSequentially(http, indexUrl, newIds);
                totalBooksInIndex += newIds.size();
                IndexStatusSnapshot statusAfterTier = fetchIndexStatus(http, indexUrl);

                Map<String, Object> tierRow = new LinkedHashMap<>();
                tierRow.put("timestamp", RunArtifacts.utcNow());
                tierRow.put("run_id", runId);
                tierRow.put("design", design);
                tierRow.put("scaling_configuration", scaling);
                tierRow.put("cumulative_books", targetSize);
                tierRow.put("incremental_books", newIds.size());
                tierRow.put("ingestion_elapsed_seconds", StatsCalculator.round3(ingestElapsed));
                tierRow.put("ingestion_docs_per_second", StatsCalculator.round3(newIds.size() / ingestElapsed));
                tierRow.put("index_elapsed_seconds", StatsCalculator.round3(indexElapsed));
                tierRow.put("index_docs_per_second", StatsCalculator.round3(newIds.size() / indexElapsed));
                tierRow.put("real_postings", realPostings);
                tierRow.put("real_postings_per_second", StatsCalculator.round3(realPostings / indexElapsed));
                tierRow.put("index_books_reported", statusAfterTier.booksIndexed());
                tierRow.put("index_size_mb", statusAfterTier.sizeMb());
                ingestionRows.add(tierRow);

                // Fixed-size incremental batch at current index size (Priority 1)
                List<Integer> incIds = range(incrementalCursor, incrementalCursor + incrementalBatchSize);
                incrementalCursor += incrementalBatchSize;
                IndexStatusSnapshot statusBeforeInc = fetchIndexStatus(http, indexUrl);

                sampler.setPhase("incremental_ingestion");
                double incIngestElapsed = ingestSequentially(http, ingestUrl, incIds);

                sampler.setPhase("incremental_indexing");
                long incRealPostings = countRealPostings(corpus, incIds);
                double incIndexElapsed = indexSequentially(http, indexUrl, incIds);
                IndexStatusSnapshot statusAfterInc = fetchIndexStatus(http, indexUrl);

                Map<String, Object> incRow = new LinkedHashMap<>();
                incRow.put("timestamp", RunArtifacts.utcNow());
                incRow.put("run_id", runId);
                incRow.put("design", design);
                incRow.put("scaling_configuration", scaling);
                incRow.put("baseline_tier_books", targetSize);
                incRow.put("index_size_before_books", totalBooksInIndex);
                incRow.put("index_size_before_mb", statusBeforeInc.sizeMb());
                incRow.put("index_size_after_mb", statusAfterInc.sizeMb());
                incRow.put("batch_books", incrementalBatchSize);
                incRow.put("ingestion_elapsed_seconds", StatsCalculator.round3(incIngestElapsed));
                incRow.put("index_elapsed_seconds", StatsCalculator.round3(incIndexElapsed));
                incRow.put("index_docs_per_second", StatsCalculator.round3(incrementalBatchSize / incIndexElapsed));
                incRow.put("real_postings", incRealPostings);
                incRow.put("real_postings_per_second", StatsCalculator.round3(incRealPostings / incIndexElapsed));
                incrementalRows.add(incRow);

                totalBooksInIndex += incrementalBatchSize;
                indexedSoFar = targetSize;
            }

            // Clean per-document freshness probes (measured individually from index commit to /search visibility)
            sampler.setPhase("freshness");
            for (int p = 0; p < freshnessProbes; p++) {
                int probeId = freshnessCursor++;
                ingestSequentially(http, ingestUrl, List.of(probeId));
                long commitStartedNanos = System.nanoTime();
                indexSequentially(http, indexUrl, List.of(probeId));
                long commitCompletedNanos = System.nanoTime();
                FreshnessOutcome outcome = waitForBookVisibility(http, gatewayUrl, probeId,
                        freshnessTimeoutSeconds, commitCompletedNanos);
                Map<String, Object> fRow = new LinkedHashMap<>();
                fRow.put("timestamp", RunArtifacts.utcNow());
                fRow.put("run_id", runId);
                fRow.put("design", design);
                fRow.put("scaling_configuration", scaling);
                fRow.put("book_id", probeId);
                fRow.put("update_duration_ms", StatsCalculator.round3((commitCompletedNanos - commitStartedNanos) / 1_000_000.0));
                fRow.put("freshness_ms", outcome.freshnessMs() == null ? null : StatsCalculator.round3(outcome.freshnessMs()));
                fRow.put("search_http_status", outcome.status());
                fRow.put("worker_id", outcome.workerId());
                fRow.put("served_version", outcome.servedVersion());
                fRow.put("found", outcome.freshnessMs() != null);
                freshnessRows.add(fRow);
                totalBooksInIndex++;
            }

            // Ensure Nginx/Consul gateway has converged before equivalence verification & timed search windows
            http.waitForGatewaySearch(gatewayUrl, searchQueries.get(0), Duration.ofSeconds(20), 1_000L);

            // Wait until every search replica behind Nginx round-robin serves the latest probed book
            waitForAllSearchReplicas(http, gatewayUrl, freshnessCursor - 1, 8, freshnessTimeoutSeconds);

            // Verify search equivalence across all benchmark queries before timed load windows (Priority 2)
            EquivalenceVerification verification = verifySearchEquivalence(
                    http, gatewayUrl, searchQueries, bookIdStart, freshnessCursor - 1);
            equivalenceCheck = verification.summary();
            expectedQueryResults = new LinkedHashMap<>();
            expectedQueryResults.put("timestamp", RunArtifacts.utcNow());
            expectedQueryResults.put("run_id", runId);
            expectedQueryResults.put("design", design);
            expectedQueryResults.put("scaling_configuration", scaling);
            expectedQueryResults.put("seed", seed);
            expectedQueryResults.put("words_per_book", wordsPerBook);
            expectedQueryResults.put("vocab_size", vocabSize);
            expectedQueryResults.put("queries", verification.queryResults());

            // Sustained search windows with concurrent warm-up & repetitions (Priority 3)
            for (int concurrency : concurrencies) {
                sampler.setPhase("search_c" + concurrency);
                for (int rep = 1; rep <= repetitions; rep++) {
                    SearchLoadRunner.WindowResult res = loadRunner.runWindow(
                            gatewayUrl, concurrency, durationSeconds, warmupSeconds, searchQueries, runId, rep);
                    searchSummaries.add(res.summary());
                    searchObservations.addAll(res.observations());
                }
            }
            sampler.stop();
            resourceSamples = sampler.samples();
        }

        searchAggregated = SearchLoadRunner.aggregateByConcurrency(runId, searchSummaries);

        Map<String, Object> parameters = new LinkedHashMap<>();
        parameters.put("batch_sizes", tiers);
        parameters.put("incremental_batch_size", incrementalBatchSize);
        parameters.put("freshness_probes", freshnessProbes);
        parameters.put("words_per_book", wordsPerBook);
        parameters.put("vocab_size", vocabSize);
        parameters.put("seed", seed);
        parameters.put("concurrency", concurrencies);
        parameters.put("duration_seconds", durationSeconds);
        parameters.put("warmup_seconds", warmupSeconds);
        parameters.put("repetitions", repetitions);
        parameters.put("search_query", searchQueries.get(0));
        parameters.put("search_queries", searchQueries);

        List<Map<String, Object>> resourceRows = resourceSamples.stream().map(ResourceSample::toRow).toList();
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("run_id", runId);
        root.put("design", design);
        root.put("scaling_configuration", scaling);
        root.put("environment", EnvironmentMetadata.capture());
        root.put("parameters", parameters);
        root.put("equivalence_check", equivalenceCheck);
        root.put("ingestion_and_indexing", ingestionRows);
        root.put("fixed_batch_incremental_indexing", incrementalRows);
        root.put("freshness", freshnessRows);
        root.put("search_load", searchSummaries);
        root.put("search_aggregated", searchAggregated);
        root.put("resource_samples", resourceRows);

        RunArtifacts.writeJson(outDir.resolve("benchmark.json"), root);
        RunArtifacts.writeJson(outDir.resolve("expected_query_results.json"), expectedQueryResults);
        RunArtifacts.writeCsv(outDir.resolve("ingestion-indexing.csv"), List.of(
                "timestamp", "run_id", "design", "scaling_configuration", "cumulative_books", "incremental_books",
                "ingestion_elapsed_seconds", "ingestion_docs_per_second", "index_elapsed_seconds",
                "index_docs_per_second", "real_postings", "real_postings_per_second",
                "index_books_reported", "index_size_mb"), ingestionRows);
        RunArtifacts.writeCsv(outDir.resolve("incremental-indexing.csv"), List.of(
                "timestamp", "run_id", "design", "scaling_configuration", "baseline_tier_books",
                "index_size_before_books", "index_size_before_mb", "index_size_after_mb", "batch_books",
                "ingestion_elapsed_seconds", "index_elapsed_seconds", "index_docs_per_second",
                "real_postings", "real_postings_per_second"), incrementalRows);
        RunArtifacts.writeCsv(outDir.resolve("freshness.csv"), List.of(
                "timestamp", "run_id", "design", "scaling_configuration", "book_id", "update_duration_ms",
                "freshness_ms", "search_http_status", "worker_id", "served_version", "found"), freshnessRows);
        RunArtifacts.writeCsv(outDir.resolve("search-summary.csv"), List.of(
                "timestamp", "run_id", "repetition", "concurrency", "query_count", "duration_seconds", "warmup_seconds",
                "warmup_requests", "warmup_errors", "requests", "requests_per_second", "mean_ms",
                "p50_ms", "p95_ms", "p99_ms", "max_ms", "errors"), searchSummaries);
        RunArtifacts.writeCsv(outDir.resolve("search-aggregated.csv"), List.of(
                "run_id", "concurrency", "repetitions", "rps_mean", "rps_stddev", "rps_ci95",
                "mean_ms", "mean_ms_ci95", "p95_ms_mean", "p95_ms_stddev", "p95_ms_ci95",
                "p99_ms_mean", "total_errors"), searchAggregated);
        RunArtifacts.writeCsv(outDir.resolve("search-load.csv"), List.of(
                "timestamp", "run_id", "repetition", "concurrency", "worker_thread", "query",
                "http_status", "latency_ms", "worker_id", "node_host", "served_version", "error"), searchObservations);
        RunArtifacts.writeCsv(outDir.resolve(ResourceSampler.outputFileName(hostLabel)),
                ResourceSample.CSV_COLUMNS, resourceRows);
        writeMarkdownSummary(outDir.resolve("benchmark.md"), runId, design, scaling,
                ingestionRows, incrementalRows, searchAggregated);

        System.out.println(outDir.toAbsolutePath());
        return 0;
    }

    private record IndexStatusSnapshot(int booksIndexed, double sizeMb) {}
    private record FreshnessOutcome(Double freshnessMs, Integer status, String workerId, String servedVersion) {}
    record EquivalenceVerification(Map<String, Object> summary, List<Map<String, Object>> queryResults) {}

    static List<String> resolveSearchQueries(ArgParser parser, DeterministicCorpusGenerator corpus) {
        List<String> multi = parser.getCsvList("search-queries", "");
        if (!multi.isEmpty()) {
            return List.copyOf(new LinkedHashSet<>(multi));
        }
        if (parser.has("search-query")) {
            String single = parser.get("search-query", "").trim();
            if (!single.isEmpty()) {
                return List.of(single);
            }
        }
        return corpus.defaultBenchmarkQueries();
    }

    private static double ingestSequentially(DevopsHttp http, String ingestUrl, List<Integer> ids) throws Exception {
        long t0 = System.nanoTime();
        for (int bookId : ids) {
            DevopsHttp.Response resp = http.post(ingestUrl + "/ingest/" + bookId + "?wait=true",
                    null, Duration.ofSeconds(310));
            if (resp.status() == null || (resp.status() != 200 && resp.status() != 202)) {
                throw new IllegalStateException("Ingestion failed for book " + bookId + ": HTTP "
                        + resp.status() + " " + resp.rawBody() + " " + resp.error());
            }
            String status = bodyStatus(resp);
            long deadline = System.nanoTime() + Duration.ofSeconds(300).toNanos();
            while (!isDurableStatus(status) && System.nanoTime() < deadline) {
                DevopsHttp.Response check = http.get(ingestUrl + "/ingest/status/" + bookId, Duration.ofSeconds(15));
                status = bodyStatus(check);
                if ("failed".equals(status)) {
                    throw new IllegalStateException("Crawl failed for book " + bookId + ": " + check.rawBody());
                }
                Thread.sleep(150);
            }
            if (!isDurableStatus(status)) {
                throw new IllegalStateException("Book " + bookId + " was not durably ingested within 300s");
            }
        }
        return Math.max(0.001, (System.nanoTime() - t0) / 1_000_000_000.0);
    }

    private static double indexSequentially(DevopsHttp http, String indexUrl, List<Integer> ids) {
        long t0 = System.nanoTime();
        for (int bookId : ids) {
            DevopsHttp.Response resp = http.post(indexUrl + "/internal/index/update/" + bookId,
                    null, Duration.ofSeconds(120));
            if (resp.status() == null || resp.status() != 200) {
                throw new IllegalStateException("Indexing failed for book " + bookId + ": HTTP "
                        + resp.status() + " " + resp.rawBody() + " " + resp.error());
            }
        }
        return Math.max(0.001, (System.nanoTime() - t0) / 1_000_000_000.0);
    }

    private static FreshnessOutcome waitForBookVisibility(DevopsHttp http, String gatewayUrl, int bookId,
                                                          int timeoutSeconds, long commitNanos) throws Exception {
        String query = DeterministicCorpusGenerator.uniqueTermFor(bookId);
        String url = gatewayUrl + "/search?q=" + DevopsHttp.encodeParam(query);
        long deadline = System.nanoTime() + Duration.ofSeconds(timeoutSeconds).toNanos();
        DevopsHttp.Response last = null;
        while (System.nanoTime() < deadline) {
            last = http.get(url, Duration.ofSeconds(5));
            if (Integer.valueOf(200).equals(last.status()) && resultContainsBook(last, bookId)) {
                double ms = (System.nanoTime() - commitNanos) / 1_000_000.0;
                return new FreshnessOutcome(ms, last.status(), last.header("X-Worker-Id"), last.header("X-Served-Version"));
            }
            Thread.sleep(100);
        }
        return new FreshnessOutcome(null, last == null ? null : last.status(),
                last == null ? "" : last.header("X-Worker-Id"),
                last == null ? "" : last.header("X-Served-Version"));
    }

    private static void waitForAllSearchReplicas(DevopsHttp http, String gatewayUrl, int bookId,
                                                 int requiredConsecutiveHits, int timeoutSeconds) throws Exception {
        String query = DeterministicCorpusGenerator.uniqueTermFor(bookId);
        String url = DevopsHttp.stripTrailingSlash(gatewayUrl) + "/search?q=" + DevopsHttp.encodeParam(query);
        long deadline = System.nanoTime() + Duration.ofSeconds(timeoutSeconds).toNanos();
        int consecutiveHits = 0;
        while (System.nanoTime() < deadline) {
            DevopsHttp.Response res = http.get(url, Duration.ofSeconds(5));
            if (Integer.valueOf(200).equals(res.status()) && resultContainsBook(res, bookId)) {
                if (++consecutiveHits >= requiredConsecutiveHits) {
                    return;
                }
                Thread.sleep(25);
            } else {
                consecutiveHits = 0;
                Thread.sleep(200);
            }
        }
    }

    static EquivalenceVerification verifySearchEquivalence(DevopsHttp http, String gatewayUrl,
                                                           List<String> searchQueries, int firstBookId, int probeBookId) {
        String baseUrl = DevopsHttp.stripTrailingSlash(gatewayUrl);
        String primaryQuery = searchQueries.get(0);
        String firstUnique = DeterministicCorpusGenerator.uniqueTermFor(firstBookId);
        String probeUnique = DeterministicCorpusGenerator.uniqueTermFor(probeBookId);

        LinkedHashSet<String> termsToVerify = new LinkedHashSet<>(searchQueries);
        termsToVerify.add(firstUnique);
        termsToVerify.add(probeUnique);

        List<Map<String, Object>> queryResults = new ArrayList<>(termsToVerify.size());
        Map<String, Map<String, Object>> byTerm = new LinkedHashMap<>();
        boolean allHttp200 = true;
        boolean anyDuplicates = false;

        for (String term : termsToVerify) {
            Map<String, Object> record = collectPaginatedQueryResult(http, baseUrl, term);
            queryResults.add(record);
            byTerm.put(term, record);
            if (!Integer.valueOf(200).equals(record.get("http_status"))) {
                allHttp200 = false;
            }
            if (Boolean.TRUE.equals(record.get("duplicate_ids"))) {
                anyDuplicates = true;
            }
        }

        Map<String, Object> primaryRec = byTerm.getOrDefault(primaryQuery, Map.of());
        int commonTotal = primaryRec.get("total") instanceof Number n ? n.intValue() : 0;
        boolean firstFound = containsBookId(byTerm.get(firstUnique), firstBookId);
        boolean probeFound = containsBookId(byTerm.get(probeUnique), probeBookId);

        Map<String, Object> eq = new LinkedHashMap<>();
        eq.put("common_query", primaryQuery);
        eq.put("common_total", commonTotal);
        eq.put("queries_verified", queryResults.size());
        eq.put("expected_results_file", "expected_query_results.json");
        eq.put("all_http_200", allHttp200);
        eq.put("duplicate_ids_detected", anyDuplicates);
        eq.put("first_book_found", firstFound);
        eq.put("probe_book_found", probeFound);
        eq.put("passed", allHttp200 && !anyDuplicates && commonTotal > 0 && firstFound && probeFound);
        return new EquivalenceVerification(eq, queryResults);
    }

    private static Map<String, Object> collectPaginatedQueryResult(DevopsHttp http, String baseUrl, String term) {
        final int pageSize = 100;
        final int maxOffset = 100_000;
        int offset = 0;
        int total = 0;
        Integer lastStatus = null;
        boolean duplicates = false;
        Set<Integer> seen = new HashSet<>();
        List<Integer> collected = new ArrayList<>();

        while (offset < maxOffset) {
            String url = baseUrl + "/search?q=" + DevopsHttp.encodeParam(term)
                    + "&limit=" + pageSize + "&offset=" + offset;
            DevopsHttp.Response resp = http.get(url, Duration.ofSeconds(10));
            lastStatus = resp.status();
            Map<String, Object> body = resp.bodyAsMap();
            if (!Integer.valueOf(200).equals(lastStatus) || body == null) {
                break;
            }
            if (offset == 0 && body.get("total") instanceof Number n) {
                total = n.intValue();
            }
            List<Integer> pageIds = extractBookIds(body);
            for (Integer id : pageIds) {
                if (!seen.add(id)) {
                    duplicates = true;
                }
                collected.add(id);
            }
            if (pageIds.isEmpty() || offset + pageIds.size() >= total || pageIds.size() < pageSize) {
                break;
            }
            offset += pageIds.size();
        }
        Collections.sort(collected);

        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("query", term);
        entry.put("http_status", lastStatus);
        entry.put("total", total);
        entry.put("returned_count", collected.size());
        entry.put("duplicate_ids", duplicates);
        entry.put("book_ids", collected);
        return entry;
    }

    private static List<Integer> extractBookIds(Map<String, Object> body) {
        if (body == null || !(body.get("results") instanceof List<?> results)) {
            return List.of();
        }
        List<Integer> ids = new ArrayList<>(results.size());
        for (Object item : results) {
            if (item instanceof Map<?, ?> m) {
                Object id = m.get("book_id") != null ? m.get("book_id") : m.get("id");
                if (id instanceof Number n) {
                    ids.add(n.intValue());
                } else if (id != null) {
                    try {
                        ids.add(Integer.parseInt(String.valueOf(id).trim()));
                    } catch (NumberFormatException ignored) {
                        // Ignore non-numeric IDs
                    }
                }
            }
        }
        return ids;
    }

    private static boolean containsBookId(Map<String, Object> queryRecord, int targetBookId) {
        if (queryRecord == null || !(queryRecord.get("book_ids") instanceof List<?> ids)) {
            return false;
        }
        for (Object item : ids) {
            if (item instanceof Number n && n.intValue() == targetBookId) {
                return true;
            }
        }
        return false;
    }

    private static IndexStatusSnapshot fetchIndexStatus(DevopsHttp http, String indexUrl) {
        DevopsHttp.Response resp = http.get(indexUrl + "/internal/index/status", Duration.ofSeconds(10));
        Map<String, Object> body = resp.bodyAsMap();
        if (body == null) return new IndexStatusSnapshot(-1, 0.0);
        int count = body.get("books_indexed") instanceof Number n ? n.intValue() : -1;
        double size = body.get("index_size_MB") instanceof Number n ? n.doubleValue() : 0.0;
        return new IndexStatusSnapshot(count, size);
    }

    private static long countRealPostings(DeterministicCorpusGenerator corpus, List<Integer> ids) {
        long sum = 0L;
        for (int id : ids) {
            sum += corpus.realPostingsCount(id);
        }
        return sum;
    }

    static boolean resultContainsBook(DevopsHttp.Response resp, int bookId) {
        Map<String, Object> body = resp == null ? null : resp.bodyAsMap();
        if (body == null || !(body.get("results") instanceof List<?> results)) return false;
        String target = String.valueOf(bookId);
        for (Object item : results) {
            if (item instanceof Map<?, ?> m) {
                Object id = m.get("book_id") != null ? m.get("book_id") : m.get("id");
                if (id != null) {
                    String s = id instanceof Number n ? String.valueOf(n.intValue()) : String.valueOf(id);
                    if (target.equals(s)) return true;
                }
            }
        }
        return false;
    }

    private static String bodyStatus(DevopsHttp.Response resp) {
        Map<String, Object> body = resp == null ? null : resp.bodyAsMap();
        return body != null && body.get("status") != null ? String.valueOf(body.get("status")) : "";
    }

    private static boolean isDurableStatus(String status) {
        return "downloaded".equals(status) || "already_downloaded".equals(status) || "available".equals(status);
    }

    private static List<Integer> range(int startInclusive, int endExclusive) {
        List<Integer> list = new ArrayList<>(Math.max(0, endExclusive - startInclusive));
        for (int i = startInclusive; i < endExclusive; i++) list.add(i);
        return list;
    }

    private static void writeMarkdownSummary(Path path, String runId, String design, String scaling,
                                             List<Map<String, Object>> tiers, List<Map<String, Object>> inc,
                                             List<Map<String, Object>> searchAgg) throws Exception {
        StringBuilder md = new StringBuilder();
        md.append("# Benchmark run — ").append(runId).append("\n\n");
        md.append("- Design: `").append(design).append("`, Scaling: `").append(scaling).append("`\n");
        md.append("- Postings counts are real unique postings computed via `BodyTokenizer`; resource telemetry ran across all phases.\n\n");
        md.append("## Corpus growth tiers\n\n");
        md.append("| Cumulative docs | Added docs | Ingest docs/s | Index docs/s | Real postings/s | Index MB |\n");
        md.append("|---:|---:|---:|---:|---:|---:|\n");
        for (Map<String, Object> row : tiers) {
            md.append(String.format(Locale.ROOT, "| %s | %s | %.2f | %.2f | %.2f | %.2f |\n",
                    row.get("cumulative_books"), row.get("incremental_books"),
                    ((Number) row.get("ingestion_docs_per_second")).doubleValue(),
                    ((Number) row.get("index_docs_per_second")).doubleValue(),
                    ((Number) row.get("real_postings_per_second")).doubleValue(),
                    ((Number) row.get("index_size_mb")).doubleValue()));
        }
        md.append("\n## Fixed-batch incremental indexing\n\n");
        md.append("| Index docs before | Batch docs | Index s | Index docs/s | Real postings/s |\n");
        md.append("|---:|---:|---:|---:|---:|\n");
        for (Map<String, Object> row : inc) {
            md.append(String.format(Locale.ROOT, "| %s | %s | %.3f | %.2f | %.2f |\n",
                    row.get("index_size_before_books"), row.get("batch_books"),
                    ((Number) row.get("index_elapsed_seconds")).doubleValue(),
                    ((Number) row.get("index_docs_per_second")).doubleValue(),
                    ((Number) row.get("real_postings_per_second")).doubleValue()));
        }
        md.append("\n## Sustained search load (aggregated across repetitions, 95% CI)\n\n");
        md.append("| Concurrency | Reps | req/s mean ± CI95 | Mean ms ± CI95 | p95 ms ± CI95 | Errors |\n");
        md.append("|---:|---:|---:|---:|---:|---:|\n");
        for (Map<String, Object> row : searchAgg) {
            md.append(String.format(Locale.ROOT, "| %s | %s | %.2f ± %.2f | %.2f ± %.2f | %.2f ± %.2f | %s |\n",
                    row.get("concurrency"), row.get("repetitions"),
                    ((Number) row.get("rps_mean")).doubleValue(), ((Number) row.get("rps_ci95")).doubleValue(),
                    ((Number) row.get("mean_ms")).doubleValue(), ((Number) row.get("mean_ms_ci95")).doubleValue(),
                    ((Number) row.get("p95_ms_mean")).doubleValue(), ((Number) row.get("p95_ms_ci95")).doubleValue(),
                    row.get("total_errors")));
        }
        Files.writeString(path, md.toString(), StandardCharsets.UTF_8);
    }
}
