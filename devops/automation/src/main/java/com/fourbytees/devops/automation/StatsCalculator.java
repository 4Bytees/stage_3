package com.fourbytees.devops.automation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Statistical aggregations for benchmark windows and multi-repetition confidence intervals (95% CI).
 */
public final class StatsCalculator {
    private static final double[] T_CRIT_95 = {
            Double.NaN,
            12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228,
            2.201, 2.179, 2.160, 2.145, 2.131, 2.120, 2.110, 2.101, 2.093, 2.086,
            2.080, 2.074, 2.069, 2.064, 2.060, 2.056, 2.052, 2.048, 2.045, 2.042
    };

    private StatsCalculator() {}

    public static double percentile(List<Double> values, double p) {
        if (values == null || values.isEmpty()) return 0.0;
        List<Double> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        int idx = Math.max(0, (int) Math.ceil(p * sorted.size()) - 1);
        return sorted.get(Math.min(idx, sorted.size() - 1));
    }

    public static double mean(List<Double> values) {
        if (values == null || values.isEmpty()) return 0.0;
        double sum = 0.0;
        for (double v : values) sum += v;
        return sum / values.size();
    }

    public static double sampleStdDev(List<Double> values) {
        if (values == null || values.size() < 2) return 0.0;
        double avg = mean(values);
        double sq = 0.0;
        for (double v : values) {
            double d = v - avg;
            sq += d * d;
        }
        return Math.sqrt(sq / (values.size() - 1));
    }

    /** Half-width of the 95% confidence interval around the mean ({@code t * s / sqrt(n)}). */
    public static double ci95HalfWidth(List<Double> values) {
        if (values == null || values.size() < 2) return 0.0;
        int n = values.size();
        int df = n - 1;
        double tCrit = df < T_CRIT_95.length ? T_CRIT_95[df] : 1.96;
        return tCrit * sampleStdDev(values) / Math.sqrt(n);
    }

    public static double max(List<Double> values) {
        if (values == null || values.isEmpty()) return 0.0;
        double m = values.get(0);
        for (double v : values) {
            if (v > m) m = v;
        }
        return m;
    }

    public static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }

    public static double round3(double v) {
        return Math.round(v * 1000.0) / 1000.0;
    }
}
