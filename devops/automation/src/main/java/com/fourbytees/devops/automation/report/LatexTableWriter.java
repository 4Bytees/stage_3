package com.fourbytees.devops.automation.report;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Generates clean, properly escaped LaTeX tables in {@code report/generated/}.
 */
public final class LatexTableWriter {
    private LatexTableWriter() {}

    public static void writeAll(List<RunLoader.LoadedRun> runs, Path outputDir) throws IOException {
        Files.createDirectories(outputDir);
        writeTabularxTable(outputDir.resolve("table_node_task_matrix.tex"),
                "Node-by-task execution evidence.", "tab:node-task-matrix",
                ">{\\raggedright\\arraybackslash}p{2.3cm}ll>{\\raggedright\\arraybackslash}X>{\\raggedright\\arraybackslash}X>{\\raggedright\\arraybackslash}X",
                List.of("run_id", "Node host", "Worker ID", "Crawl / ingest evidence", "Index evidence", "Search evidence"),
                collectMatrixRows(runs));

        writeResizedTable(outputDir.resolve("table_benchmark_comparison.tex"),
                "Benchmark comparison by design and scaling configuration (mean ± 95% CI when repeated).",
                "tab:benchmark-comparison",
                "lllrrrrrr",
                List.of("run_id", "Design", "Config", "Ingest docs/s", "Index docs/s", "Real postings/s",
                        "Freshness ms", "Search req/s (max c)", "p95 ms (max c)"),
                collectBenchmarkRows(runs));

        writeResizedTable(outputDir.resolve("table_incremental_indexing.tex"),
                "Fixed-batch incremental indexing cost across growing index sizes.",
                "tab:incremental-indexing",
                "lllrrrrr",
                List.of("run_id", "Design", "Config", "Index docs before", "Batch docs",
                        "Index elapsed (s)", "Index docs/s", "Real postings/s"),
                collectIncrementalRows(runs));

        writeResizedTable(outputDir.resolve("table_chaos_integrity.tex"),
                "Availability phases and post-recovery integrity reconciliation.",
                "tab:chaos-integrity",
                "llllrrrrrr",
                List.of("run_id", "Design", "Stopped", "Phase", "HTTP 200", "5xx/timeout",
                        "IDs checked", "Confirmed lost", "In-flight", "Duplicates"),
                collectChaosRows(runs));
    }

    public static void writeTable(Path path, String caption, String label,
                                  List<String> headers, List<List<String>> rows) throws IOException {
        writeResizedTable(path, caption, label, "l".repeat(headers.size()), headers, rows);
    }

    private static void writeResizedTable(Path path, String caption, String label, String colSpec,
                                          List<String> headers, List<List<String>> rows) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append("\\begin{table}[htbp]\n\\centering\n\\scriptsize\n");
        sb.append("\\caption{").append(texEscape(caption)).append("}\n");
        sb.append("\\label{").append(texEscape(label)).append("}\n");
        sb.append("\\resizebox{\\textwidth}{!}{%\n");
        sb.append("\\begin{tabular}{").append(colSpec).append("}\n\\toprule\n");
        sb.append(joinEscaped(headers, false)).append(" \\\\\n\\midrule\n");
        if (rows.isEmpty()) {
            sb.append("\\multicolumn{").append(headers.size()).append("}{c}{No matching run artifacts found} \\\\\n");
        } else {
            for (List<String> row : rows) {
                sb.append(joinEscaped(row, false)).append(" \\\\\n");
            }
        }
        sb.append("\\bottomrule\n\\end{tabular}%\n}\n\\end{table}\n");
        Files.writeString(path, sb.toString(), StandardCharsets.UTF_8);
    }

    private static void writeTabularxTable(Path path, String caption, String label, String colSpec,
                                           List<String> headers, List<List<String>> rows) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append("\\begin{table}[htbp]\n\\centering\n\\scriptsize\n");
        sb.append("\\setlength{\\tabcolsep}{4pt}\n");
        sb.append("\\caption{").append(texEscape(caption)).append("}\n");
        sb.append("\\label{").append(texEscape(label)).append("}\n");
        sb.append("\\begin{tabularx}{\\textwidth}{").append(colSpec).append("}\n\\toprule\n");
        sb.append(joinEscaped(headers, false)).append(" \\\\\n\\midrule\n");
        if (rows.isEmpty()) {
            sb.append("\\multicolumn{").append(headers.size()).append("}{c}{No matching run artifacts found} \\\\\n");
        } else {
            for (List<String> row : rows) {
                sb.append(joinEscaped(row, true)).append(" \\\\\n");
            }
        }
        sb.append("\\bottomrule\n\\end{tabularx}\n\\end{table}\n");
        Files.writeString(path, sb.toString(), StandardCharsets.UTF_8);
    }

    public static String texEscape(String raw) {
        return texEscapeInternal(raw, false);
    }

    private static String texEscapeInternal(String raw, boolean allowBreaks) {
        if (raw == null || raw.isBlank()) return "n/a";
        StringBuilder out = new StringBuilder(raw.length() + 24);
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            switch (c) {
                case '\\' -> out.append("\\textbackslash{}");
                case '&' -> out.append("\\&");
                case '%' -> out.append("\\%");
                case '$' -> out.append("\\$");
                case '#' -> out.append("\\#");
                case '_' -> out.append(allowBreaks ? "\\_\\allowbreak{}" : "\\_");
                case '-' -> out.append(allowBreaks ? "-\\allowbreak{}" : "-");
                case '{' -> out.append("\\{");
                case '}' -> out.append("\\}");
                case '~' -> out.append("\\textasciitilde{}");
                case '^' -> out.append("\\textasciicircum{}");
                case '±' -> out.append("$\\pm$");
                default -> out.append(c);
            }
        }
        return out.toString();
    }

    private static String joinEscaped(List<String> cells, boolean allowBreaks) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < cells.size(); i++) {
            if (i > 0) sb.append(" & ");
            sb.append(texEscapeInternal(cells.get(i), allowBreaks));
        }
        return sb.toString();
    }

    @SuppressWarnings("unchecked")
    private static List<List<String>> collectMatrixRows(List<RunLoader.LoadedRun> runs) {
        List<List<String>> rows = new ArrayList<>();
        for (RunLoader.LoadedRun run : runs) {
            if (run.matrix() == null) continue;
            List<Map<String, Object>> ops = asMapList(run.matrix().get("operations"));
            Map<String, Map<String, List<String>>> grouped = new LinkedHashMap<>();
            for (Map<String, Object> op : ops) {
                String nodeHost = str(op.get("node_host"), "unknown-node");
                String workerId = str(op.get("worker_id"), "unknown-worker");
                String key = nodeHost + "\t" + workerId;
                Map<String, List<String>> bucket = grouped.computeIfAbsent(key, k -> {
                    Map<String, List<String>> m = new LinkedHashMap<>();
                    m.put("ingest", new ArrayList<>());
                    m.put("index", new ArrayList<>());
                    m.put("search", new ArrayList<>());
                    return m;
                });
                String task = str(op.get("task"), "");
                if (!bucket.containsKey(task)) continue;
                List<String> ev = new ArrayList<>();
                String reqId = str(op.get("request_id"), "");
                String taskId = str(op.get("task_id"), "");
                if (!reqId.isEmpty()) ev.add(reqId);
                if (!taskId.isEmpty()) ev.add(taskId);
                if (op.get("http_status") != null) ev.add("HTTP " + intVal(op.get("http_status")));
                bucket.get(task).add(ev.isEmpty() ? "recorded" : String.join("; ", ev));
            }
            for (Map.Entry<String, Map<String, List<String>>> entry : grouped.entrySet()) {
                String[] parts = entry.getKey().split("\t", 2);
                rows.add(List.of(
                        run.runId(), parts[0], parts[1],
                        joinOrNa(entry.getValue().get("ingest")),
                        joinOrNa(entry.getValue().get("index")),
                        joinOrNa(entry.getValue().get("search"))
                ));
            }
        }
        return rows;
    }

    private static List<List<String>> collectBenchmarkRows(List<RunLoader.LoadedRun> runs) {
        List<List<String>> rows = new ArrayList<>();
        for (RunLoader.LoadedRun run : runs) {
            if (run.benchmark() == null) continue;
            Map<String, Object> b = run.benchmark();
            String design = niceDesign(str(b.get("design"), "unknown"));
            String scaling = str(b.get("scaling_configuration"), "unspecified");
            List<Map<String, Object>> tiers = asMapList(b.get("ingestion_and_indexing"));
            Map<String, Object> largest = tiers.stream()
                    .max((x, y) -> Double.compare(dbl(x.get("cumulative_books")), dbl(y.get("cumulative_books"))))
                    .orElse(Map.of());
            List<Double> freshVals = asMapList(b.get("freshness")).stream()
                    .filter(f -> bool(f.get("found")) && f.get("freshness_ms") instanceof Number)
                    .map(f -> dbl(f.get("freshness_ms"))).toList();
            String freshStr = freshVals.isEmpty() ? "n/a"
                    : String.format(Locale.ROOT, "%.1f", freshVals.stream().mapToDouble(d -> d).average().orElse(0));

            List<Map<String, Object>> agg = asMapList(b.get("search_aggregated"));
            String rpsStr = "n/a";
            String p95Str = "n/a";
            if (!agg.isEmpty()) {
                Map<String, Object> highest = agg.stream()
                        .max((x, y) -> Integer.compare(intVal(x.get("concurrency")), intVal(y.get("concurrency"))))
                        .orElseThrow();
                double rps = dbl(highest.get("rps_mean"));
                double rpsCi = dbl(highest.get("rps_ci95"));
                double p95 = dbl(highest.get("p95_ms_mean"));
                double p95Ci = dbl(highest.get("p95_ms_ci95"));
                int c = intVal(highest.get("concurrency"));
                rpsStr = rpsCi > 0
                        ? String.format(Locale.ROOT, "%.1f ± %.1f (c=%d)", rps, rpsCi, c)
                        : String.format(Locale.ROOT, "%.1f (c=%d)", rps, c);
                p95Str = p95Ci > 0
                        ? String.format(Locale.ROOT, "%.1f ± %.1f", p95, p95Ci)
                        : String.format(Locale.ROOT, "%.1f", p95);
            }
            double postingsPerSec = largest.containsKey("real_postings_per_second")
                    ? dbl(largest.get("real_postings_per_second"))
                    : dbl(largest.get("estimated_postings_per_second"));

            rows.add(List.of(
                    run.runId(), design, scaling,
                    String.format(Locale.ROOT, "%.2f", dbl(largest.get("ingestion_docs_per_second"))),
                    String.format(Locale.ROOT, "%.2f", dbl(largest.get("index_docs_per_second"))),
                    String.format(Locale.ROOT, "%.1f", postingsPerSec),
                    freshStr, rpsStr, p95Str
            ));
        }
        return rows;
    }

    private static List<List<String>> collectIncrementalRows(List<RunLoader.LoadedRun> runs) {
        List<List<String>> rows = new ArrayList<>();
        for (RunLoader.LoadedRun run : runs) {
            if (run.benchmark() == null) continue;
            Map<String, Object> b = run.benchmark();
            String design = niceDesign(str(b.get("design"), "unknown"));
            String scaling = str(b.get("scaling_configuration"), "unspecified");
            for (Map<String, Object> inc : asMapList(b.get("fixed_batch_incremental_indexing"))) {
                int beforeBooks = inc.containsKey("index_size_before_books")
                        ? intVal(inc.get("index_size_before_books"))
                        : intVal(inc.get("index_size_before"));
                double postPerSec = inc.containsKey("real_postings_per_second")
                        ? dbl(inc.get("real_postings_per_second"))
                        : dbl(inc.get("estimated_postings_per_second"));
                rows.add(List.of(
                        run.runId(), design, scaling,
                        String.valueOf(beforeBooks),
                        String.valueOf(intVal(inc.get("batch_books"))),
                        String.format(Locale.ROOT, "%.3f", dbl(inc.get("index_elapsed_seconds"))),
                        String.format(Locale.ROOT, "%.2f", dbl(inc.get("index_docs_per_second"))),
                        String.format(Locale.ROOT, "%.1f", postPerSec)
                ));
            }
        }
        return rows;
    }

    private static List<List<String>> collectChaosRows(List<RunLoader.LoadedRun> runs) {
        List<List<String>> rows = new ArrayList<>();
        for (RunLoader.LoadedRun run : runs) {
            if (run.chaos() == null) continue;
            Map<String, Object> c = run.chaos();
            String design = niceDesign(str(c.get("design"), "unknown"));
            int stopped = c.get("stopped_nodes") instanceof Number n
                    ? n.intValue()
                    : (c.get("containers") instanceof List<?> l ? l.size() : 0);
            int declaredTol = c.get("declared_tolerance_nodes") instanceof Number n ? n.intValue() : 1;
            boolean limitTest = c.containsKey("limit_test") ? bool(c.get("limit_test")) : stopped > declaredTol;
            String stoppedLabel = limitTest ? stopped + " (limit test)" : String.valueOf(stopped);
            List<Map<String, Object>> integrity = asMapList(c.get("integrity"));
            long lost = integrity.stream().filter(i -> bool(i.get("confirmed_lost"))).count();
            long pending = integrity.stream().filter(i -> bool(i.get("in_flight_or_pending"))).count();
            long dups = integrity.stream().filter(i -> bool(i.get("duplicate_result_ids"))).count();

            Map<String, Map<String, Object>> byPhase = new LinkedHashMap<>();
            for (Map<String, Object> av : asMapList(c.get("availability"))) {
                byPhase.put(str(av.get("phase"), ""), av);
            }
            for (String phase : List.of("warmup", "unavailable_window", "recovery")) {
                Map<String, Object> av = byPhase.getOrDefault(phase, Map.of());
                rows.add(List.of(
                        run.runId(), design, stoppedLabel, phase,
                        String.valueOf(intVal(av.get("http_200"))),
                        String.valueOf(intVal(av.get("http_5xx_or_timeout"))),
                        String.valueOf(integrity.size()),
                        String.valueOf(lost),
                        String.valueOf(pending),
                        String.valueOf(dups)
                ));
            }
        }
        return rows;
    }

    static String niceDesign(String raw) {
        if ("design-a".equals(raw)) return "Design A";
        if ("design-b".equals(raw)) return "Design B";
        return raw;
    }

    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> asMapList(Object obj) {
        if (!(obj instanceof List<?> list)) return List.of();
        List<Map<String, Object>> out = new ArrayList<>(list.size());
        for (Object item : list) {
            if (item instanceof Map<?, ?> m) out.add((Map<String, Object>) m);
        }
        return out;
    }

    private static String joinOrNa(List<String> list) {
        return list == null || list.isEmpty() ? "n/a" : String.join(" | ", list);
    }

    private static String str(Object obj, String def) {
        if (obj == null) return def;
        String s = String.valueOf(obj);
        return s.isBlank() ? def : s;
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

    private static boolean bool(Object obj) {
        if (obj instanceof Boolean b) return b;
        return obj != null && "true".equalsIgnoreCase(String.valueOf(obj));
    }
}
