package com.fourbytees.devops.automation;

import com.fourbytees.devops.automation.report.ChartRenderer;
import com.fourbytees.devops.automation.report.PairedRunValidator;
import com.fourbytees.devops.automation.report.ReportGeneratorCommand;
import com.fourbytees.devops.automation.report.RunLoader;
import com.fourbytees.devops.monitor.ArgParser;
import com.fourbytees.devops.monitor.DevopsHttp;
import com.fourbytees.devops.monitor.ResourceSample;
import com.fourbytees.devops.monitor.RunArtifacts;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AutomationUnitTest {
    @TempDir
    Path tempDir;

    @Test
    void computesPercentilesStdDevAndStudentTCi95Accurately() {
        List<Double> values = List.of(10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0, 90.0, 100.0);
        assertEquals(50.0, StatsCalculator.percentile(values, 0.50), 0.001);
        assertEquals(100.0, StatsCalculator.percentile(values, 0.95), 0.001);
        assertEquals(55.0, StatsCalculator.mean(values), 0.001);
        assertEquals(30.2765, StatsCalculator.sampleStdDev(values), 0.001);

        // 3 repetitions: [100, 110, 120] -> mean=110, s=10, df=2 -> t=4.303 -> ci95 = 4.303 * 10 / sqrt(3) = 24.843
        List<Double> reps = List.of(100.0, 110.0, 120.0);
        assertEquals(110.0, StatsCalculator.mean(reps), 0.001);
        assertEquals(10.0, StatsCalculator.sampleStdDev(reps), 0.001);
        assertEquals(24.843, StatsCalculator.ci95HalfWidth(reps), 0.01);
    }

    @Test
    void deterministicCorpusProducesRealisticRealPostingsAndServesOverHttp() throws Exception {
        DeterministicCorpusGenerator gen = new DeterministicCorpusGenerator(400, 2_000, 42L);
        String book1a = gen.generateBook(101);
        String book1b = gen.generateBook(101);
        assertEquals(book1a, book1b, "corpus must be strictly deterministic");
        assertTrue(book1a.contains("*** START OF THE PROJECT GUTENBERG EBOOK ***"));
        assertTrue(book1a.contains("commonterm"));
        assertTrue(book1a.contains(DeterministicCorpusGenerator.uniqueTermFor(101)));
        int realPostings = gen.realPostingsCount(101);
        assertTrue(realPostings > 100, "realistic 400-word book must yield >100 unique postings, got " + realPostings);

        HttpServer server = CorpusServerCommand.startServer("127.0.0.1", 0, gen);
        try {
            DevopsHttp http = new DevopsHttp();
            int port = server.getAddress().getPort();
            DevopsHttp.Response direct = http.get("http://127.0.0.1:" + port + "/101", Duration.ofSeconds(5));
            assertEquals(200, direct.status());
            assertEquals(book1a, direct.rawBody());

            DevopsHttp.Response gutenbergPath = http.get(
                    "http://127.0.0.1:" + port + "/cache/epub/101/pg101.txt", Duration.ofSeconds(5));
            assertEquals(200, gutenbergPath.status());
            assertEquals(book1a, gutenbergPath.rawBody());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void pairedValidatorDetectsParameterMismatchesAndAcceptsPairedMockRuns() {
        List<RunLoader.LoadedRun> matched = RunLoader.mockRuns();
        assertTrue(PairedRunValidator.validate(matched).isEmpty(), "mock sample runs should be validly paired");

        Map<String, Object> mismatchedB = new LinkedHashMap<>(matched.get(1).benchmark());
        mismatchedB.put("parameters", Map.of(
                "batch_sizes", List.of(25, 100),
                "incremental_batch_size", 20,
                "words_per_book", 400,
                "concurrency", List.of(1, 8, 16),
                "duration_seconds", 30
        ));
        List<RunLoader.LoadedRun> broken = List.of(
                matched.get(0),
                new RunLoader.LoadedRun("bad-b", mismatchedB, null, null, null)
        );
        List<PairedRunValidator.PairingIssue> issues = PairedRunValidator.validate(broken);
        assertFalse(issues.isEmpty());
        assertTrue(issues.stream().anyMatch(i -> i.message().contains("batch_sizes")));
        assertTrue(issues.stream().anyMatch(i -> i.message().contains("duration_seconds")));
    }

    @Test
    void pureJavaReportGeneratorEmitsFivePngsAndFourLatexTablesInTempDir() throws Exception {
        Path outDir = tempDir.resolve("generated");
        int code = ReportGeneratorCommand.run(new String[] {
                "--mock-sample", "--strict-pairing", "--output-dir", outDir.toString()
        });
        assertEquals(0, code);

        List<String> expectedPngs = List.of(
                "fig_scaling_throughput_latency.png",
                "fig_indexing_and_freshness.png",
                "fig_incremental_indexing_cost.png",
                "fig_resource_footprint.png",
                "fig_chaos_timeline.png"
        );
        for (String png : expectedPngs) {
            Path file = outDir.resolve(png);
            assertTrue(Files.isRegularFile(file), "missing chart " + png);
            byte[] bytes = Files.readAllBytes(file);
            assertTrue(bytes.length > 5_000, "chart PNG looks unexpectedly small: " + png);
            // PNG magic bytes: 0x89 0x50 0x4E 0x47
            assertEquals((byte) 0x89, bytes[0]);
            assertEquals((byte) 'P', bytes[1]);
            assertEquals((byte) 'N', bytes[2]);
            assertEquals((byte) 'G', bytes[3]);
        }

        List<String> expectedTables = List.of(
                "table_node_task_matrix.tex",
                "table_benchmark_comparison.tex",
                "table_incremental_indexing.tex",
                "table_chaos_integrity.tex"
        );
        for (String tex : expectedTables) {
            Path file = outDir.resolve(tex);
            assertTrue(Files.isRegularFile(file), "missing LaTeX table " + tex);
            String content = Files.readString(file, StandardCharsets.UTF_8);
            assertTrue(content.contains("\\begin{table}"));
            assertTrue(content.contains("\\end{table}"));
        }
        String incTable = Files.readString(outDir.resolve("table_incremental_indexing.tex"), StandardCharsets.UTF_8);
        assertTrue(incTable.contains("Design A"));
        assertTrue(incTable.contains("Design B"));
    }

    @Test
    void chaosAvailabilitySummarySeparatesSearchIngestAndIndexErrorsByPhase() {
        List<Map<String, Object>> obs = List.of(
                Map.of("phase", "warmup", "operation", "search", "http_status", 200, "latency_ms", 12.0),
                Map.of("phase", "unavailable_window", "operation", "search", "http_status", 503, "latency_ms", 80.0),
                Map.of("phase", "unavailable_window", "operation", "ingest", "http_status", 503, "latency_ms", 40.0),
                Map.of("phase", "unavailable_window", "operation", "index", "http_status", 500, "latency_ms", 50.0),
                Map.of("phase", "recovery", "operation", "search", "http_status", 200, "latency_ms", 18.0)
        );
        List<Map<String, Object>> summary = ChaosCommand.summarizeAvailability(
                "run-c", "design-b", "3n", 2, obs, 20.0, 25.0);
        assertEquals(3, summary.size());
        Map<String, Object> unavail = summary.get(1);
        assertEquals("unavailable_window", unavail.get("phase"));
        assertEquals(2, unavail.get("stopped_nodes"));
        assertEquals(1, unavail.get("declared_tolerance_nodes"));
        assertEquals(Boolean.TRUE, unavail.get("limit_test"));
        assertEquals(1L, unavail.get("http_5xx_or_timeout"));
        assertEquals(1L, unavail.get("ingest_errors"));
        assertEquals(1L, unavail.get("index_errors"));
    }

    @Test
    void chaosLatexTableLabelsLimitTestsAndEveryAutomationSubcommandSupportsHelp() throws Exception {
        for (String cmd : List.of("corpus-server", "seed", "benchmark", "chaos", "report")) {
            assertEquals(0, AutomationMain.dispatch(new String[] {cmd, "--help"}), cmd + " --help");
            assertEquals(0, AutomationMain.dispatch(new String[] {cmd, "-h"}), cmd + " -h");
        }

        Map<String, Object> limitChaos = new LinkedHashMap<>();
        limitChaos.put("run_id", "limit-run");
        limitChaos.put("design", "design-b");
        limitChaos.put("stopped_nodes", 2);
        limitChaos.put("declared_tolerance_nodes", 1);
        limitChaos.put("limit_test", true);
        limitChaos.put("availability", List.of(
                Map.of("phase", "warmup", "http_200", 10, "http_5xx_or_timeout", 0),
                Map.of("phase", "unavailable_window", "http_200", 0, "http_5xx_or_timeout", 10),
                Map.of("phase", "recovery", "http_200", 10, "http_5xx_or_timeout", 0)
        ));
        limitChaos.put("integrity", List.of());

        Path outDir = tempDir.resolve("limit-tex");
        com.fourbytees.devops.automation.report.LatexTableWriter.writeAll(
                List.of(new RunLoader.LoadedRun("limit-run", null, null, limitChaos, null)), outDir);
        String tex = Files.readString(outDir.resolve("table_chaos_integrity.tex"), StandardCharsets.UTF_8);
        assertTrue(tex.contains("2 (limit test)"), tex);
    }

    @Test
    void multiTermSearchLoadRunnerRotatesQueriesAndBenchmarkResolvesFlags() throws Exception {
        DeterministicCorpusGenerator corpus = new DeterministicCorpusGenerator(400, 2_000, 42L);
        List<String> defaults = corpus.defaultBenchmarkQueries();
        assertTrue(defaults.size() >= 8, "default query mix should cover frequent/medium/rare terms");
        assertEquals("commonterm", defaults.get(0));

        assertEquals(List.of("alpha", "beta", "gamma"),
                BenchmarkCommand.resolveSearchQueries(
                        ArgParser.parse(new String[] {"--search-queries", "alpha,beta,gamma"}, Set.of()), corpus));
        assertEquals(List.of("solo"),
                BenchmarkCommand.resolveSearchQueries(
                        ArgParser.parse(new String[] {"--search-query", "solo"}, Set.of()), corpus));
        assertEquals(defaults,
                BenchmarkCommand.resolveSearchQueries(ArgParser.parse(new String[] {}, Set.of()), corpus));

        Map<String, AtomicInteger> hitsByQuery = new ConcurrentHashMap<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/search", ex -> {
            Map<String, String> params = parseQueryParams(ex.getRequestURI().getRawQuery());
            String q = params.getOrDefault("q", "");
            hitsByQuery.computeIfAbsent(q, k -> new AtomicInteger()).incrementAndGet();
            writeJson(ex, 200, "{\"total\":1,\"results\":[{\"book_id\":100000}]}");
        });
        server.start();
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();
            SearchLoadRunner runner = new SearchLoadRunner(new DevopsHttp());
            SearchLoadRunner.WindowResult multi = runner.runWindow(
                    base, 2, 1, 0, List.of("alpha", "beta", "gamma"), "run-multi", 1);
            assertEquals(3, multi.summary().get("query_count"));
            assertTrue(hitsByQuery.getOrDefault("alpha", new AtomicInteger()).get() > 0);
            assertTrue(hitsByQuery.getOrDefault("beta", new AtomicInteger()).get() > 0);
            assertTrue(hitsByQuery.getOrDefault("gamma", new AtomicInteger()).get() > 0);
            assertTrue(multi.observations().stream().allMatch(o -> o.get("query") != null));

            SearchLoadRunner.WindowResult legacy = runner.runWindow(base, 1, 1, 0, "solo", "run-legacy", 1);
            assertEquals(1, legacy.summary().get("query_count"));
            assertTrue(hitsByQuery.getOrDefault("solo", new AtomicInteger()).get() > 0);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void equivalenceVerificationPaginatesSortsBookIdsAndPairedValidatorChecksEquivalence() throws Exception {
        List<Integer> commonIdsDesc = new ArrayList<>();
        for (int id = 100_104; id >= 100_000; id--) {
            commonIdsDesc.add(id);
        }
        String firstUnique = DeterministicCorpusGenerator.uniqueTermFor(100_000);
        String probeUnique = DeterministicCorpusGenerator.uniqueTermFor(100_104);

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/search", ex -> {
            Map<String, String> params = parseQueryParams(ex.getRequestURI().getRawQuery());
            String q = params.getOrDefault("q", "");
            int offset = Integer.parseInt(params.getOrDefault("offset", "0"));
            int limit = Integer.parseInt(params.getOrDefault("limit", "20"));
            List<Integer> all = switch (q) {
                case "commonterm" -> commonIdsDesc;
                case "lexaterm" -> List.of(100_010, 100_002, 100_050);
                default -> {
                    if (firstUnique.equals(q)) yield List.of(100_000);
                    if (probeUnique.equals(q)) yield List.of(100_104);
                    yield List.of();
                }
            };
            int from = Math.min(offset, all.size());
            int to = Math.min(offset + limit, all.size());
            List<Map<String, Object>> page = all.subList(from, to).stream()
                    .map(id -> Map.<String, Object>of("book_id", id)).toList();
            String json = RunArtifacts.gson().toJson(Map.of(
                    "query", q, "total", all.size(), "offset", offset, "limit", limit, "results", page));
            writeJson(ex, 200, json);
        });
        server.start();
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();
            BenchmarkCommand.EquivalenceVerification ver = BenchmarkCommand.verifySearchEquivalence(
                    new DevopsHttp(), base, List.of("commonterm", "lexaterm"), 100_000, 100_104);
            assertEquals(Boolean.TRUE, ver.summary().get("passed"));
            assertEquals(4, ver.queryResults().size());

            Map<String, Object> commonEntry = ver.queryResults().get(0);
            assertEquals("commonterm", commonEntry.get("query"));
            assertEquals(105, commonEntry.get("total"));
            assertEquals(105, commonEntry.get("returned_count"));
            assertEquals(Boolean.FALSE, commonEntry.get("duplicate_ids"));
            List<Integer> expectedSorted = new ArrayList<>(commonIdsDesc);
            Collections.sort(expectedSorted);
            assertEquals(expectedSorted, commonEntry.get("book_ids"));

            // Persist paired Design A and Design B runs with expected_query_results.json
            Path runsDir = tempDir.resolve("eq-runs");
            Map<String, Object> sharedParams = Map.of(
                    "batch_sizes", List.of(25, 100),
                    "incremental_batch_size", 20,
                    "words_per_book", 400,
                    "concurrency", List.of(1, 8),
                    "duration_seconds", 60,
                    "search_queries", List.of("commonterm", "lexaterm")
            );
            Map<String, Object> expectedDoc = Map.of("run_id", "r", "queries", ver.queryResults());
            RunArtifacts.writeJson(runsDir.resolve("run-a/benchmark.json"), Map.of(
                    "run_id", "run-a", "design", "design-a", "scaling_configuration", "4n",
                    "parameters", sharedParams, "resource_samples", List.of()));
            RunArtifacts.writeJson(runsDir.resolve("run-a/expected_query_results.json"), expectedDoc);
            RunArtifacts.writeJson(runsDir.resolve("run-b/benchmark.json"), Map.of(
                    "run_id", "run-b", "design", "design-b", "scaling_configuration", "4n",
                    "parameters", sharedParams, "resource_samples", List.of()));
            RunArtifacts.writeJson(runsDir.resolve("run-b/expected_query_results.json"), expectedDoc);

            List<RunLoader.LoadedRun> loadedMatched = RunLoader.loadRuns(runsDir);
            assertTrue(PairedRunValidator.validate(loadedMatched).isEmpty(), "identical equivalence files must pair cleanly");

            // Now introduce a search equivalence drift in Design B and verify PairedRunValidator catches it
            Map<String, Object> driftedDoc = Map.of("run_id", "run-b", "queries", List.of(
                    Map.of("query", "commonterm", "total", 104, "book_ids", expectedSorted.subList(0, 104)),
                    Map.of("query", "lexaterm", "total", 3, "book_ids", List.of(100_002, 100_010, 100_050)),
                    Map.of("query", firstUnique, "total", 1, "book_ids", List.of(100_000)),
                    Map.of("query", probeUnique, "total", 1, "book_ids", List.of(100_104))
            ));
            RunArtifacts.writeJson(runsDir.resolve("run-b/expected_query_results.json"), driftedDoc);
            List<PairedRunValidator.PairingIssue> issues = PairedRunValidator.validate(RunLoader.loadRuns(runsDir));
            assertTrue(issues.stream().anyMatch(i -> i.message().contains("Search equivalence mismatch")),
                    "expected equivalence mismatch issue, got: " + issues);
        } finally {
            server.stop(0);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void runLoaderMergesMultiHostResourceCsvsAndDeduplicatesWithoutRemoteDockerApi() throws Exception {
        Path runsDir = tempDir.resolve("multi-host-runs");
        Path runDir = runsDir.resolve("lab-4n-a");
        Map<String, Object> s1 = new ResourceSample(
                "2026-01-01T10:00:01Z", "lab-4n-a", "design-a", "4n", "search_c8",
                "node1", "design-a-worker-1", 31.5, 420.0, 1000.0, 2000.0, 0.0, 0.0, "").toRow();
        Map<String, Object> s1Extra = new ResourceSample(
                "2026-01-01T10:00:02Z", "lab-4n-a", "design-a", "4n", "search_c8",
                "node1", "design-a-worker-1", 33.0, 425.0, 1500.0, 2500.0, 0.0, 0.0, "").toRow();
        Map<String, Object> s2a = new ResourceSample(
                "2026-01-01T10:00:01Z", "lab-4n-a", "design-a", "4n", "search_c8",
                "node2", "design-a-worker-1", 28.0, 390.0, 3000.0, 4000.0, 0.0, 0.0, "").toRow();
        Map<String, Object> s2b = new ResourceSample(
                "2026-01-01T10:00:02Z", "lab-4n-a", "design-a", "4n", "search_c8",
                "node2", "design-a-worker-1", 29.0, 395.0, 3500.0, 4500.0, 0.0, 0.0, "").toRow();
        Map<String, Object> s3 = new ResourceSample(
                "2026-01-01T10:00:01Z", "lab-4n-a", "design-a", "4n", "search_c8",
                "node3", "design-a-worker-1", 45.0, 512.0, 9000.0, 12000.0, 0.0, 0.0, "").toRow();

        RunArtifacts.writeJson(runDir.resolve("benchmark.json"), Map.of(
                "run_id", "lab-4n-a", "design", "design-a", "scaling_configuration", "4n",
                "resource_samples", List.of(s1)));
        // resources.csv duplicates s1 and adds s1Extra; resources-node2.csv and resources-node3.csv add other PCs
        RunArtifacts.writeCsv(runDir.resolve("resources.csv"), ResourceSample.CSV_COLUMNS, List.of(s1, s1Extra));
        RunArtifacts.writeCsv(runDir.resolve("resources-node2.csv"), ResourceSample.CSV_COLUMNS, List.of(s2a, s2b));
        RunArtifacts.writeCsv(runDir.resolve("resources-node3.csv"), ResourceSample.CSV_COLUMNS, List.of(s3));

        List<RunLoader.LoadedRun> loaded = RunLoader.loadRuns(runsDir);
        assertEquals(1, loaded.size());
        List<Map<String, Object>> merged = (List<Map<String, Object>>) loaded.get(0).benchmark().get("resource_samples");
        assertEquals(5, merged.size(), "must merge resources.csv + resources-*.csv without duplicating s1");

        Set<Object> hosts = new java.util.LinkedHashSet<>();
        for (Map<String, Object> row : merged) {
            hosts.add(row.get("host"));
        }
        assertEquals(Set.of("node1", "node2", "node3"), hosts);
        Map<String, Object> node3Row = merged.stream().filter(r -> "node3".equals(r.get("host"))).findFirst().orElseThrow();
        assertEquals(9000.0, ((Number) node3Row.get("net_in_bytes")).doubleValue(), 0.01);
        assertEquals(12000.0, ((Number) node3Row.get("net_out_bytes")).doubleValue(), 0.01);

        Path chartOut = tempDir.resolve("merged-charts");
        ChartRenderer.renderAll(loaded, chartOut);
        assertTrue(Files.isRegularFile(chartOut.resolve("fig_resource_footprint.png")));
    }

    @Test
    void chartRendererDeduplicatesDuplicateDesignAndScalingRunsDeterministically() throws Exception {
        List<RunLoader.LoadedRun> baseMocks = RunLoader.mockRuns();
        Map<String, Object> olderA = new LinkedHashMap<>(baseMocks.get(0).benchmark());
        olderA.put("run_id", "20260101T090000Z-older");
        olderA.put("environment", Map.of("captured_at_utc", "2026-01-01T09:00:00Z"));

        Map<String, Object> newerA = new LinkedHashMap<>(baseMocks.get(0).benchmark());
        newerA.put("run_id", "20260101T110000Z-newer");
        newerA.put("environment", Map.of("captured_at_utc", "2026-01-01T11:00:00Z"));

        List<RunLoader.LoadedRun> runsWithDuplicate = List.of(
                new RunLoader.LoadedRun("20260101T090000Z-older", olderA, null, null, null),
                new RunLoader.LoadedRun("20260101T110000Z-newer", newerA, null, null, null),
                baseMocks.get(1)
        );

        List<RunLoader.LoadedRun> selected = ChartRenderer.selectLatestPerDesignAndScaling(runsWithDuplicate);
        assertEquals(2, selected.size(), "must keep exactly one run per (design, scaling_configuration)");
        assertTrue(selected.stream().anyMatch(r -> "20260101T110000Z-newer".equals(r.runId())),
                "must select latest run by captured_at_utc/runId");
        assertFalse(selected.stream().anyMatch(r -> "20260101T090000Z-older".equals(r.runId())));

        Path outDir = tempDir.resolve("dedup-charts");
        ChartRenderer.renderAll(runsWithDuplicate, outDir);
        assertTrue(Files.isRegularFile(outDir.resolve("fig_scaling_throughput_latency.png")));
        assertTrue(Files.isRegularFile(outDir.resolve("fig_incremental_indexing_cost.png")));
    }

    @Test
    void pairedValidatorAcceptsOutOfScopeResidualBookIdsWithInfoAndFailsOnInScopeDiscrepancies() throws Exception {
        // Deterministic scope: book_id_start=100000, batch_sizes=[25, 100], incremental_batch_size=20, freshness_probes=5
        // In-scope intervals: tiers [100000..100099], incremental [110100..110139], freshness [150100..150104] (145 books)
        Map<String, Object> scopedParams = new LinkedHashMap<>();
        scopedParams.put("book_id_start", 100_000);
        scopedParams.put("batch_sizes", List.of(25, 100));
        scopedParams.put("incremental_batch_size", 20);
        scopedParams.put("freshness_probes", 5);
        scopedParams.put("words_per_book", 400);
        scopedParams.put("concurrency", List.of(1, 8, 16));
        scopedParams.put("duration_seconds", 20);
        scopedParams.put("search_queries", List.of("commonterm", "lexaterm"));

        List<Integer> inScopeCommon = new ArrayList<>();
        for (int id = 100_000; id < 100_100; id++) inScopeCommon.add(id);
        for (int id = 110_100; id < 110_140; id++) inScopeCommon.add(id);
        for (int id = 150_100; id < 150_105; id++) inScopeCommon.add(id);
        List<Integer> inScopeLexA = List.of(100_000, 100_042, 110_105, 150_102);

        // (a) Valid in-scope equivalence with differing out-of-scope residual IDs from prior 500-book runs
        List<Integer> idsWithResidualsA = new ArrayList<>(inScopeCommon);
        idsWithResidualsA.addAll(List.of(100_300, 110_500));
        Collections.sort(idsWithResidualsA);

        List<Integer> idsWithResidualsB = new ArrayList<>(inScopeCommon);
        idsWithResidualsB.addAll(List.of(100_255, 100_300, 110_500, 110_579, 150_502));
        Collections.sort(idsWithResidualsB);

        List<Integer> lexAWithResidualsB = new ArrayList<>(inScopeLexA);
        lexAWithResidualsB.add(100_255);
        Collections.sort(lexAWithResidualsB);

        Path runsDir = tempDir.resolve("scoped-eq-runs");
        RunArtifacts.writeJson(runsDir.resolve("run-a/benchmark.json"), Map.of(
                "run_id", "run-a", "design", "design-a", "scaling_configuration", "4n",
                "parameters", scopedParams, "resource_samples", List.of()));
        RunArtifacts.writeJson(runsDir.resolve("run-a/expected_query_results.json"), Map.of(
                "run_id", "run-a", "queries", List.of(
                        Map.of("query", "commonterm", "total", idsWithResidualsA.size(), "book_ids", idsWithResidualsA),
                        Map.of("query", "lexaterm", "total", inScopeLexA.size(), "book_ids", inScopeLexA)
                )));

        RunArtifacts.writeJson(runsDir.resolve("run-b/benchmark.json"), Map.of(
                "run_id", "run-b", "design", "design-b", "scaling_configuration", "4n",
                "parameters", scopedParams, "resource_samples", List.of()));
        RunArtifacts.writeJson(runsDir.resolve("run-b/expected_query_results.json"), Map.of(
                "run_id", "run-b", "queries", List.of(
                        Map.of("query", "commonterm", "total", idsWithResidualsB.size(), "book_ids", idsWithResidualsB),
                        Map.of("query", "lexaterm", "total", lexAWithResidualsB.size(), "book_ids", lexAWithResidualsB)
                )));

        PairedRunValidator.ValidationReport validReport =
                PairedRunValidator.validateWithReport(RunLoader.loadRuns(runsDir));
        assertTrue(validReport.issues().isEmpty(),
                "identical in-scope IDs with out-of-scope residuals must pass strict pairing, got: " + validReport.issues());
        assertEquals(1, validReport.infoMessages().size(), "must record INFO summary for out-of-scope residuals");
        assertTrue(validReport.infoMessages().get(0).contains("INFO [PairedRunValidator] [4n]"));
        assertTrue(validReport.infoMessages().get(0).contains("design-a=2, design-b=5 (delta=3)"));

        // (b.1) Strict failure when an in-scope ID is missing in Design B (e.g. freshness probe 150_104 dropped)
        List<Integer> missingInScopeB = new ArrayList<>(idsWithResidualsB);
        missingInScopeB.remove(Integer.valueOf(150_104));
        RunArtifacts.writeJson(runsDir.resolve("run-b/expected_query_results.json"), Map.of(
                "run_id", "run-b", "queries", List.of(
                        Map.of("query", "commonterm", "total", missingInScopeB.size(), "book_ids", missingInScopeB),
                        Map.of("query", "lexaterm", "total", lexAWithResidualsB.size(), "book_ids", lexAWithResidualsB)
                )));
        List<PairedRunValidator.PairingIssue> missingIssues =
                PairedRunValidator.validate(RunLoader.loadRuns(runsDir));
        assertEquals(1, missingIssues.size());
        assertTrue(missingIssues.get(0).message().contains("within experiment scope"));

        // (b.2) Strict failure when an extra in-scope ID appears in Design B (e.g. extra hit 100_099 on lexaterm)
        List<Integer> extraInScopeLexB = new ArrayList<>(lexAWithResidualsB);
        extraInScopeLexB.add(100_099);
        Collections.sort(extraInScopeLexB);
        RunArtifacts.writeJson(runsDir.resolve("run-b/expected_query_results.json"), Map.of(
                "run_id", "run-b", "queries", List.of(
                        Map.of("query", "commonterm", "total", idsWithResidualsB.size(), "book_ids", idsWithResidualsB),
                        Map.of("query", "lexaterm", "total", extraInScopeLexB.size(), "book_ids", extraInScopeLexB)
                )));
        List<PairedRunValidator.PairingIssue> extraIssues =
                PairedRunValidator.validate(RunLoader.loadRuns(runsDir));
        assertEquals(1, extraIssues.size());
        assertTrue(extraIssues.get(0).message().contains("lexaterm"));
        assertTrue(extraIssues.get(0).message().contains("within experiment scope"));
    }

    private static Map<String, String> parseQueryParams(String rawQuery) {
        Map<String, String> map = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isBlank()) return map;
        for (String pair : rawQuery.split("&")) {
            String[] kv = pair.split("=", 2);
            String key = URLDecoder.decode(kv[0], StandardCharsets.UTF_8);
            String val = kv.length > 1 ? URLDecoder.decode(kv[1], StandardCharsets.UTF_8) : "";
            map.put(key, val);
        }
        return map;
    }

    private static void writeJson(com.sun.net.httpserver.HttpExchange ex, int status, String json) throws java.io.IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.getResponseHeaders().set("X-Worker-Id", "worker-mock");
        ex.getResponseHeaders().set("X-Node-Host", "mock-host");
        ex.getResponseHeaders().set("X-Served-Version", "1");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }
}
