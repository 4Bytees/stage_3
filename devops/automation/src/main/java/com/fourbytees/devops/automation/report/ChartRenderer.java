package com.fourbytees.devops.automation.report;

import org.knowm.xchart.BitmapEncoder;
import org.knowm.xchart.CategoryChart;
import org.knowm.xchart.CategoryChartBuilder;
import org.knowm.xchart.XYChart;
import org.knowm.xchart.XYChartBuilder;
import org.knowm.xchart.style.Styler;

import javax.imageio.ImageIO;
import java.awt.Color;
import java.awt.Font;
import java.awt.Graphics2D;
import java.awt.image.BufferedImage;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Pure-Java 300-DPI PNG figure generator backed by XChart (zero Python / Matplotlib dependency).
 * Generates all five figures required by Stage 3:
 * <ol>
 *   <li>{@code fig_scaling_throughput_latency.png} — all concurrency curves (throughput &amp; p95 latency)</li>
 *   <li>{@code fig_indexing_and_freshness.png} — indexing throughput and clean per-document freshness</li>
 *   <li>{@code fig_incremental_indexing_cost.png} — fixed-batch update cost vs growing index size</li>
 *   <li>{@code fig_resource_footprint.png} — CPU and memory separated by (design, scaling_configuration, container)</li>
 *   <li>{@code fig_chaos_timeline.png} — rolling search success rate and latency across chaos phases</li>
 * </ol>
 */
public final class ChartRenderer {
    static {
        System.setProperty("java.awt.headless", "true");
    }

    private static final int DPI = 300;
    private static final List<String> SCALING_ORDER = List.of("baseline-2n", "3n", "4n", "process-scaling");

    private ChartRenderer() {}

    public static void renderAll(List<RunLoader.LoadedRun> runs, Path outputDir) throws IOException {
        Files.createDirectories(outputDir);
        List<RunLoader.LoadedRun> dedupedBenchmarks = selectLatestPerDesignAndScaling(runs);
        renderScalingChart(dedupedBenchmarks, outputDir.resolve("fig_scaling_throughput_latency.png"));
        renderIndexingAndFreshnessChart(dedupedBenchmarks, outputDir.resolve("fig_indexing_and_freshness.png"));
        renderIncrementalIndexingChart(dedupedBenchmarks, outputDir.resolve("fig_incremental_indexing_cost.png"));
        renderResourceFootprintChart(dedupedBenchmarks, outputDir.resolve("fig_resource_footprint.png"));
        renderChaosTimelineChart(runs, outputDir.resolve("fig_chaos_timeline.png"));
    }

    /**
     * Deterministically deduplicates benchmark runs sharing the same {@code (design, scaling_configuration)}
     * by selecting the most recent run (by {@code environment.captured_at_utc} then {@code run_id}),
     * preventing XChart duplicate-series crashes when retried runs remain under {@code results/runs/}.
     */
    public static List<RunLoader.LoadedRun> selectLatestPerDesignAndScaling(List<RunLoader.LoadedRun> runs) {
        Map<String, List<RunLoader.LoadedRun>> grouped = new LinkedHashMap<>();
        for (RunLoader.LoadedRun run : runs) {
            if (run == null || run.benchmark() == null) continue;
            String design = str(run.benchmark().get("design"));
            String scaling = str(run.benchmark().get("scaling_configuration"));
            grouped.computeIfAbsent(design + "\t" + scaling, k -> new ArrayList<>()).add(run);
        }

        List<RunLoader.LoadedRun> selected = new ArrayList<>(grouped.size());
        Comparator<RunLoader.LoadedRun> recencyOrder = Comparator
                .comparing(ChartRenderer::benchmarkCapturedInstant)
                .thenComparing(RunLoader.LoadedRun::runId);

        for (Map.Entry<String, List<RunLoader.LoadedRun>> entry : grouped.entrySet()) {
            List<RunLoader.LoadedRun> candidates = entry.getValue();
            if (candidates.size() == 1) {
                selected.add(candidates.get(0));
            } else {
                List<RunLoader.LoadedRun> ordered = candidates.stream().sorted(recencyOrder).toList();
                RunLoader.LoadedRun latest = ordered.get(ordered.size() - 1);
                List<String> ignored = ordered.subList(0, ordered.size() - 1).stream()
                        .map(RunLoader.LoadedRun::runId).toList();
                String[] parts = entry.getKey().split("\t", 2);
                System.err.printf(
                        "WARN [ChartRenderer]: multiple benchmark runs for (%s, %s); selected latest '%s', ignored %s%n",
                        parts[0], parts.length > 1 ? parts[1] : "", latest.runId(), ignored);
                selected.add(latest);
            }
        }
        return sortedBenchmarkRuns(selected);
    }

    private static Instant benchmarkCapturedInstant(RunLoader.LoadedRun run) {
        if (run == null || run.benchmark() == null) return Instant.EPOCH;
        Object envObj = run.benchmark().get("environment");
        if (envObj instanceof Map<?, ?> env) {
            Instant parsed = parseInstant(str(env.get("captured_at_utc")));
            if (parsed != null) return parsed;
        }
        return Instant.EPOCH;
    }

    private record ResourceBucketKey(String design, String scaling, String host, String container) {}

    private static void renderScalingChart(List<RunLoader.LoadedRun> runs, Path out) throws IOException {
        XYChart rpsChart = new XYChartBuilder().width(640).height(450)
                .title("Search Throughput vs Concurrency").xAxisTitle("Concurrency (clients)")
                .yAxisTitle("Requests / sec").build();
        XYChart p95Chart = new XYChartBuilder().width(640).height(450)
                .title("Search p95 Latency vs Concurrency").xAxisTitle("Concurrency (clients)")
                .yAxisTitle("p95 Latency (ms)").build();
        styleXy(rpsChart);
        styleXy(p95Chart);

        boolean anySeries = false;
        double maxRps = 0.0;
        double maxP95 = 0.0;
        for (RunLoader.LoadedRun run : sortedBenchmarkRuns(runs)) {
            Map<String, Object> b = run.benchmark();
            String label = LatexTableWriter.niceDesign(str(b.get("design"))) + " (" + str(b.get("scaling_configuration")) + ")";
            List<Map<String, Object>> agg = LatexTableWriter.asMapList(b.get("search_aggregated"));
            Map<Integer, double[]> points = new TreeMap<>();
            if (!agg.isEmpty()) {
                for (Map<String, Object> row : agg) {
                    points.put(intVal(row.get("concurrency")),
                            new double[] {dbl(row.get("rps_mean")), dbl(row.get("p95_ms_mean"))});
                }
            } else {
                for (Map<String, Object> row : LatexTableWriter.asMapList(b.get("search_load"))) {
                    points.put(intVal(row.get("concurrency")),
                            new double[] {dbl(row.get("requests_per_second")), dbl(row.get("p95_ms"))});
                }
            }
            if (points.isEmpty()) continue;
            List<Double> xs = points.keySet().stream().map(Integer::doubleValue).toList();
            List<Double> rps = points.values().stream().map(v -> v[0]).toList();
            List<Double> p95 = points.values().stream().map(v -> v[1]).toList();
            maxRps = Math.max(maxRps, rps.stream().mapToDouble(Double::doubleValue).max().orElse(0.0));
            maxP95 = Math.max(maxP95, p95.stream().mapToDouble(Double::doubleValue).max().orElse(0.0));
            rpsChart.addSeries(label, xs, rps);
            p95Chart.addSeries(label, xs, p95);
            anySeries = true;
        }
        if (!anySeries) {
            rpsChart.addSeries("No data", List.of(0.0), List.of(0.0));
            p95Chart.addSeries("No data", List.of(0.0), List.of(0.0));
        } else {
            rpsChart.getStyler().setYAxisMin(0.0);
            if (maxRps > 0.0) rpsChart.getStyler().setYAxisMax(maxRps * 1.12);
            p95Chart.getStyler().setYAxisMin(0.0);
            if (maxP95 > 0.0) p95Chart.getStyler().setYAxisMax(maxP95 * 1.12);
        }
        saveSideBySide(rpsChart, p95Chart, out);
    }

    private static void renderIndexingAndFreshnessChart(List<RunLoader.LoadedRun> runs, Path out) throws IOException {
        CategoryChart idxChart = new CategoryChartBuilder().width(640).height(450)
                .title("Indexing Throughput (Largest Tier)").xAxisTitle("Design / Config")
                .yAxisTitle("Docs / sec").build();
        CategoryChart freshChart = new CategoryChartBuilder().width(640).height(450)
                .title("Clean Index Freshness (Commit to /search)").xAxisTitle("Design / Config")
                .yAxisTitle("Freshness (ms)").build();
        styleCategory(idxChart);
        styleCategory(freshChart);
        enableBarValueLabels(idxChart, "#,##0.##");
        enableBarValueLabels(freshChart, "#,##0.#");

        List<String> labels = new ArrayList<>();
        List<Double> docsPerSec = new ArrayList<>();
        List<Double> freshMs = new ArrayList<>();
        for (RunLoader.LoadedRun run : sortedBenchmarkRuns(runs)) {
            Map<String, Object> b = run.benchmark();
            List<Map<String, Object>> tiers = LatexTableWriter.asMapList(b.get("ingestion_and_indexing"));
            if (tiers.isEmpty()) continue;
            Map<String, Object> largest = tiers.stream()
                    .max(Comparator.comparingDouble(r -> dbl(r.get("cumulative_books")))).orElseThrow();
            labels.add(LatexTableWriter.niceDesign(str(b.get("design"))) + " (" + str(b.get("scaling_configuration")) + ")");
            docsPerSec.add(dbl(largest.get("index_docs_per_second")));
            double meanFresh = LatexTableWriter.asMapList(b.get("freshness")).stream()
                    .filter(f -> Boolean.TRUE.equals(f.get("found")) && f.get("freshness_ms") instanceof Number)
                    .mapToDouble(f -> dbl(f.get("freshness_ms"))).average().orElse(0.0);
            freshMs.add(meanFresh);
        }
        if (labels.isEmpty()) {
            labels = List.of("No data");
            docsPerSec = List.of(0.0);
            freshMs = List.of(0.0);
        } else {
            double maxDocs = docsPerSec.stream().mapToDouble(Double::doubleValue).max().orElse(0.0);
            idxChart.getStyler().setYAxisMin(0.0);
            if (maxDocs > 0.0) {
                idxChart.getStyler().setYAxisMax(maxDocs * 1.18);
            }
            boolean allPositiveFresh = freshMs.stream().allMatch(v -> v > 0.0);
            double maxFresh = freshMs.stream().mapToDouble(Double::doubleValue).max().orElse(0.0);
            if (allPositiveFresh) {
                freshChart.setYAxisTitle("Freshness (ms, log scale)");
                freshChart.getStyler().setYAxisLogarithmic(true);
                freshChart.getStyler().setYAxisLogarithmicDecadeOnly(true);
                double minFresh = freshMs.stream().mapToDouble(Double::doubleValue).min().orElse(1.0);
                freshChart.getStyler().setYAxisMin(Math.min(1.0, Math.pow(10.0, Math.floor(Math.log10(minFresh)))));
                freshChart.getStyler().setYAxisMax(Math.pow(10.0, Math.ceil(Math.log10(maxFresh)) + 0.45));
            } else if (maxFresh > 0.0) {
                freshChart.getStyler().setYAxisMin(0.0);
                freshChart.getStyler().setYAxisMax(maxFresh * 1.18);
            }
        }
        if (labels.size() > 4) {
            idxChart.getStyler().setXAxisLabelRotation(20);
            freshChart.getStyler().setXAxisLabelRotation(20);
        }
        idxChart.addSeries("Index docs/s", labels, docsPerSec);
        freshChart.addSeries("Freshness (ms)", labels, freshMs);
        saveSideBySide(idxChart, freshChart, out);
    }

    private static void renderIncrementalIndexingChart(List<RunLoader.LoadedRun> runs, Path out) throws IOException {
        XYChart latencyChart = new XYChartBuilder().width(640).height(450)
                .title("Fixed-Batch Update Time vs Index Size").xAxisTitle("Existing Index Size (books)")
                .yAxisTitle("Batch Index Time (s)").build();
        XYChart throughputChart = new XYChartBuilder().width(640).height(450)
                .title("Fixed-Batch Postings/s vs Index Size").xAxisTitle("Existing Index Size (books)")
                .yAxisTitle("Real Postings / sec").build();
        styleXy(latencyChart);
        styleXy(throughputChart);

        boolean any = false;
        double maxSec = 0.0;
        double maxPostings = 0.0;
        for (RunLoader.LoadedRun run : sortedBenchmarkRuns(runs)) {
            Map<String, Object> b = run.benchmark();
            List<Map<String, Object>> incRows = LatexTableWriter.asMapList(b.get("fixed_batch_incremental_indexing"));
            if (incRows.isEmpty()) continue;
            String label = LatexTableWriter.niceDesign(str(b.get("design"))) + " (" + str(b.get("scaling_configuration")) + ")";
            List<Map<String, Object>> ordered = incRows.stream()
                    .sorted(Comparator.comparingDouble(r -> dbl(r.getOrDefault("index_size_before_books", r.get("index_size_before")))))
                    .toList();
            List<Double> xBooks = new ArrayList<>();
            List<Double> ySec = new ArrayList<>();
            List<Double> yPostings = new ArrayList<>();
            for (Map<String, Object> r : ordered) {
                xBooks.add(dbl(r.getOrDefault("index_size_before_books", r.get("index_size_before"))));
                double sec = dbl(r.get("index_elapsed_seconds"));
                double post = dbl(r.getOrDefault("real_postings_per_second", r.get("estimated_postings_per_second")));
                ySec.add(sec);
                yPostings.add(post);
                maxSec = Math.max(maxSec, sec);
                maxPostings = Math.max(maxPostings, post);
            }
            latencyChart.addSeries(label, xBooks, ySec);
            throughputChart.addSeries(label, xBooks, yPostings);
            any = true;
        }
        if (!any) {
            latencyChart.addSeries("No data", List.of(0.0), List.of(0.0));
            throughputChart.addSeries("No data", List.of(0.0), List.of(0.0));
        } else {
            latencyChart.getStyler().setYAxisMin(0.0);
            if (maxSec > 0.0) latencyChart.getStyler().setYAxisMax(maxSec * 1.15);
            throughputChart.getStyler().setYAxisMin(0.0);
            if (maxPostings > 0.0) throughputChart.getStyler().setYAxisMax(maxPostings * 1.15);
        }
        saveSideBySide(latencyChart, throughputChart, out);
    }

    private static void renderResourceFootprintChart(List<RunLoader.LoadedRun> runs, Path out) throws IOException {
        // Strictly preserve scaling_configuration so 2n/3n/4n/process-scaling are NEVER mixed together
        Map<ResourceBucketKey, List<Double>> cpuByKey = new LinkedHashMap<>();
        Map<ResourceBucketKey, List<Double>> memByKey = new LinkedHashMap<>();
        for (RunLoader.LoadedRun run : sortedBenchmarkRuns(runs)) {
            Map<String, Object> b = run.benchmark();
            String design = LatexTableWriter.niceDesign(str(b.get("design")));
            String runScaling = str(b.get("scaling_configuration"));
            for (Map<String, Object> s : LatexTableWriter.asMapList(b.get("resource_samples"))) {
                if (s.get("error") != null && !String.valueOf(s.get("error")).isBlank()) continue;
                String sampleScaling = str(s.getOrDefault("scaling_configuration", runScaling));
                if (sampleScaling.isBlank() || "unspecified".equalsIgnoreCase(sampleScaling)) {
                    sampleScaling = runScaling;
                }
                String host = str(s.get("host")).trim();
                String container = str(s.getOrDefault("container", "unknown")).trim();
                ResourceBucketKey key = new ResourceBucketKey(design, sampleScaling, host, container);
                cpuByKey.computeIfAbsent(key, k -> new ArrayList<>()).add(dbl(s.get("cpu_percent")));
                memByKey.computeIfAbsent(key, k -> new ArrayList<>()).add(dbl(s.get("mem_working_set_mib")));
            }
        }

        List<ResourceBucketKey> orderedKeys = cpuByKey.keySet().stream()
                .sorted(Comparator
                        .comparingInt((ResourceBucketKey k) -> scalingRank(k.scaling()))
                        .thenComparing(ResourceBucketKey::design)
                        .thenComparing(ResourceBucketKey::host)
                        .thenComparing(ResourceBucketKey::container))
                .toList();

        Set<String> distinctScalings = new LinkedHashSet<>();
        Map<String, Set<String>> containersPerDesignScalingHost = new LinkedHashMap<>();
        for (ResourceBucketKey k : orderedKeys) {
            distinctScalings.add(k.scaling());
            if (!k.host().isEmpty() && !"localhost".equalsIgnoreCase(k.host())) {
                String hostScope = k.design() + "\t" + k.scaling() + "\t" + k.host();
                containersPerDesignScalingHost.computeIfAbsent(hostScope, x -> new LinkedHashSet<>()).add(k.container());
            }
        }
        boolean multiScaling = distinctScalings.size() > 1;
        String singleScalingSuffix = distinctScalings.size() == 1 ? " (" + distinctScalings.iterator().next() + ")" : "";

        CategoryChart cpuChart = new CategoryChartBuilder().width(680).height(450)
                .title("Mean CPU by Design / Host" + singleScalingSuffix)
                .xAxisTitle(multiScaling ? "Design / Config / Host" : "Design / Host")
                .yAxisTitle("CPU (%)").build();
        CategoryChart memChart = new CategoryChartBuilder().width(680).height(450)
                .title("Mean Memory by Design / Host" + singleScalingSuffix)
                .xAxisTitle(multiScaling ? "Design / Config / Host" : "Design / Host")
                .yAxisTitle("Resident Memory (MiB)").build();
        styleCategory(cpuChart);
        styleCategory(memChart);
        enableBarValueLabels(cpuChart, "#,##0.#");
        enableBarValueLabels(memChart, "#,##0.#");

        List<String> labels = new ArrayList<>(orderedKeys.size());
        Set<String> usedLabels = new LinkedHashSet<>();
        for (ResourceBucketKey k : orderedKeys) {
            String shortDesign = shortenDesign(k.design());
            boolean hasRealHost = !k.host().isEmpty() && !"localhost".equalsIgnoreCase(k.host());
            boolean multipleContainersOnHost = hasRealHost
                    && containersPerDesignScalingHost
                            .getOrDefault(k.design() + "\t" + k.scaling() + "\t" + k.host(), Set.of())
                            .size() > 1;
            String target;
            if (hasRealHost) {
                target = multipleContainersOnHost
                        ? k.host() + "/" + shortenContainer(k.container())
                        : k.host();
            } else {
                target = shortenContainer(k.container());
            }
            String candidate = multiScaling
                    ? shortDesign + " " + k.scaling() + " " + target
                    : shortDesign + " " + target;
            if (!usedLabels.add(candidate)) {
                candidate = candidate + "/" + shortenContainer(k.container());
                usedLabels.add(candidate);
            }
            labels.add(candidate);
        }

        List<Double> cpuMeans = orderedKeys.stream()
                .map(k -> cpuByKey.get(k).stream().mapToDouble(d -> d).average().orElse(0.0)).toList();
        List<Double> memMeans = orderedKeys.stream()
                .map(k -> memByKey.get(k).stream().mapToDouble(d -> d).average().orElse(0.0)).toList();

        if (labels.isEmpty()) {
            labels = List.of("No data");
            cpuMeans = List.of(0.0);
            memMeans = List.of(0.0);
        } else {
            double maxCpu = cpuMeans.stream().mapToDouble(Double::doubleValue).max().orElse(0.0);
            double maxMem = memMeans.stream().mapToDouble(Double::doubleValue).max().orElse(0.0);
            cpuChart.getStyler().setYAxisMin(0.0);
            if (maxCpu > 0.0) cpuChart.getStyler().setYAxisMax(maxCpu * 1.18);
            memChart.getStyler().setYAxisMin(0.0);
            if (maxMem > 0.0) memChart.getStyler().setYAxisMax(maxMem * 1.18);
        }

        int maxLabelLen = labels.stream().mapToInt(String::length).max().orElse(0);
        if (labels.size() > 8 || maxLabelLen > 9) {
            cpuChart.getStyler().setXAxisLabelRotation(20);
            memChart.getStyler().setXAxisLabelRotation(20);
        }
        cpuChart.addSeries("CPU %", labels, cpuMeans);
        memChart.addSeries("Memory MiB", labels, memMeans);
        saveSideBySide(cpuChart, memChart, out);
    }

    private static void renderChaosTimelineChart(List<RunLoader.LoadedRun> runs, Path out) throws IOException {
        XYChart okChart = new XYChartBuilder().width(640).height(470)
                .title("Chaos Rolling Search Success Rate").xAxisTitle("Elapsed Time (s)")
                .yAxisTitle("HTTP 200 (%)").build();
        XYChart latChart = new XYChartBuilder().width(640).height(470)
                .title("Chaos Search Latency Timeline").xAxisTitle("Elapsed Time (s)")
                .yAxisTitle("Latency (ms)").build();
        styleXy(okChart);
        styleXy(latChart);
        okChart.getStyler().setLegendLayout(Styler.LegendLayout.Vertical);
        latChart.getStyler().setLegendLayout(Styler.LegendLayout.Vertical);
        okChart.getStyler().setYAxisMin(-5.0);
        okChart.getStyler().setYAxisMax(105.0);

        boolean any = false;
        double maxLat = 0.0;
        for (RunLoader.LoadedRun run : runs) {
            if (run.chaos() == null) continue;
            List<Map<String, Object>> obs = LatexTableWriter.asMapList(run.chaos().get("observations")).stream()
                    .filter(o -> "search".equals(o.get("operation")))
                    .toList();
            if (obs.isEmpty()) continue;
            Instant t0 = parseInstant(str(obs.get(0).get("timestamp")));
            List<Double> xs = new ArrayList<>();
            List<Double> okSeries = new ArrayList<>();
            List<Double> latSeries = new ArrayList<>();
            List<Double> okWindow = new ArrayList<>();
            for (int i = 0; i < obs.size(); i++) {
                Map<String, Object> o = obs.get(i);
                Instant ti = parseInstant(str(o.get("timestamp")));
                double sec = (t0 != null && ti != null) ? (ti.toEpochMilli() - t0.toEpochMilli()) / 1000.0 : i;
                xs.add(sec);
                double ok = intVal(o.get("http_status")) == 200 ? 100.0 : 0.0;
                okWindow.add(ok);
                int start = Math.max(0, okWindow.size() - 5);
                double rolling = okWindow.subList(start, okWindow.size()).stream().mapToDouble(d -> d).average().orElse(0);
                okSeries.add(rolling);
                double lat = dbl(o.get("latency_ms"));
                latSeries.add(lat);
                maxLat = Math.max(maxLat, lat);
            }
            int stopped = intVal(run.chaos().get("stopped_nodes"));
            String design = LatexTableWriter.niceDesign(str(run.chaos().get("design")));
            String prefix = design.isEmpty() ? "" : design + ": ";
            String label = prefix + run.runId() + " (" + stopped + " node" + (stopped == 1 ? "" : "s") + ")";
            okChart.addSeries(label, xs, okSeries);
            latChart.addSeries(label, xs, latSeries);
            any = true;
        }
        if (!any) {
            okChart.addSeries("No chaos runs", List.of(0.0), List.of(0.0));
            latChart.addSeries("No chaos runs", List.of(0.0), List.of(0.0));
        } else {
            latChart.getStyler().setYAxisMin(0.0);
            if (maxLat > 0.0) latChart.getStyler().setYAxisMax(maxLat * 1.12);
        }
        saveSideBySide(okChart, latChart, out);
    }

    private static void saveSideBySide(org.knowm.xchart.internal.chartpart.Chart<?, ?> left,
                                       org.knowm.xchart.internal.chartpart.Chart<?, ?> right, Path out) throws IOException {
        double scale = DPI / 72.0;
        BufferedImage leftImg = renderScaled(left, scale);
        BufferedImage rightImg = renderScaled(right, scale);
        int gap = (int) Math.round(16 * scale);
        int width = leftImg.getWidth() + rightImg.getWidth() + gap;
        int height = Math.max(leftImg.getHeight(), rightImg.getHeight());
        BufferedImage combined = new BufferedImage(width, height, BufferedImage.TYPE_INT_RGB);
        Graphics2D g = combined.createGraphics();
        try {
            g.setColor(Color.WHITE);
            g.fillRect(0, 0, width, height);
            g.drawImage(leftImg, 0, 0, null);
            g.drawImage(rightImg, leftImg.getWidth() + gap, 0, null);
        } finally {
            g.dispose();
        }
        ImageIO.write(combined, "png", out.toFile());
    }

    private static BufferedImage renderScaled(org.knowm.xchart.internal.chartpart.Chart<?, ?> chart, double scale) {
        int w = (int) Math.round(chart.getWidth() * scale);
        int h = (int) Math.round(chart.getHeight() * scale);
        BufferedImage img = new BufferedImage(w, h, BufferedImage.TYPE_INT_RGB);
        Graphics2D g = img.createGraphics();
        try {
            g.scale(scale, scale);
            chart.paint(g, chart.getWidth(), chart.getHeight());
        } finally {
            g.dispose();
        }
        return img;
    }

    private static void styleXy(XYChart chart) {
        chart.getStyler().setLocale(Locale.US);
        chart.getStyler().setLegendPosition(Styler.LegendPosition.OutsideS);
        chart.getStyler().setLegendLayout(Styler.LegendLayout.Horizontal);
        chart.getStyler().setChartBackgroundColor(Color.WHITE);
        chart.getStyler().setPlotBackgroundColor(Color.WHITE);
        chart.getStyler().setPlotGridLinesVisible(true);
        chart.getStyler().setChartPadding(10);
    }

    private static void styleCategory(CategoryChart chart) {
        chart.getStyler().setLocale(Locale.US);
        chart.getStyler().setLegendPosition(Styler.LegendPosition.OutsideS);
        chart.getStyler().setLegendLayout(Styler.LegendLayout.Horizontal);
        chart.getStyler().setChartBackgroundColor(Color.WHITE);
        chart.getStyler().setPlotBackgroundColor(Color.WHITE);
        chart.getStyler().setXAxisLabelRotation(0);
        chart.getStyler().setPlotGridLinesVisible(true);
        chart.getStyler().setChartPadding(10);
    }

    private static void enableBarValueLabels(CategoryChart chart, String decimalPattern) {
        chart.getStyler().setLabelsVisible(true);
        chart.getStyler().setLabelsPosition(0.5);
        chart.getStyler().setLabelsFontColorAutomaticEnabled(true);
        chart.getStyler().setLabelsFont(new Font(Font.SANS_SERIF, Font.BOLD, 10));
        chart.getStyler().setDecimalPattern(decimalPattern);
        chart.getStyler().setYAxisDecimalPattern(decimalPattern);
    }

    private static String shortenDesign(String design) {
        if ("Design A".equalsIgnoreCase(design) || "design-a".equalsIgnoreCase(design)) return "A";
        if ("Design B".equalsIgnoreCase(design) || "design-b".equalsIgnoreCase(design)) return "B";
        return design;
    }

    private static String shortenContainer(String container) {
        if (container == null || container.isBlank()) return "worker";
        String c = container.trim();
        if (c.startsWith("design-a-")) c = c.substring("design-a-".length());
        else if (c.startsWith("design-b-")) c = c.substring("design-b-".length());
        if (c.endsWith("-worker") && c.length() > "-worker".length()) {
            c = c.substring(0, c.length() - "-worker".length());
        }
        return c;
    }

    private static List<RunLoader.LoadedRun> sortedBenchmarkRuns(List<RunLoader.LoadedRun> runs) {
        return runs.stream()
                .filter(r -> r.benchmark() != null)
                .sorted(Comparator
                        .comparingInt((RunLoader.LoadedRun r) -> scalingRank(str(r.benchmark().get("scaling_configuration"))))
                        .thenComparing(r -> str(r.benchmark().get("design")))
                        .thenComparing(RunLoader.LoadedRun::runId))
                .toList();
    }

    private static int scalingRank(String scaling) {
        int idx = SCALING_ORDER.indexOf(scaling);
        return idx >= 0 ? idx : SCALING_ORDER.size();
    }

    private static Instant parseInstant(String raw) {
        try {
            return raw == null || raw.isBlank() ? null : Instant.parse(raw);
        } catch (Exception e) {
            return null;
        }
    }

    private static String str(Object obj) {
        return obj == null ? "" : String.valueOf(obj);
    }

    private static double dbl(Object obj) {
        if (obj instanceof Number n) return n.doubleValue();
        try {
            return obj == null ? 0.0 : Double.parseDouble(String.valueOf(obj));
        } catch (NumberFormatException e) {
            return 0.0;
        }
    }

    private static int intVal(Object obj) {
        return (int) Math.round(dbl(obj));
    }
}
