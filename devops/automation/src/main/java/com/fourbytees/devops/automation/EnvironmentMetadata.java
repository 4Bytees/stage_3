package com.fourbytees.devops.automation;

import com.fourbytees.devops.monitor.RunArtifacts;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Captures host hardware, JVM, OS, and Git commit metadata for reproducible experiment records.
 */
public final class EnvironmentMetadata {
    private EnvironmentMetadata() {}

    public static Map<String, Object> capture() {
        Map<String, Object> meta = new LinkedHashMap<>();
        meta.put("captured_at_utc", RunArtifacts.utcNow());
        meta.put("os_name", System.getProperty("os.name", "unknown"));
        meta.put("os_version", System.getProperty("os.version", "unknown"));
        meta.put("os_arch", System.getProperty("os.arch", "unknown"));
        meta.put("cpu_cores", Runtime.getRuntime().availableProcessors());
        meta.put("total_ram_mb", totalRamMb());
        meta.put("java_version", System.getProperty("java.version", "unknown"));
        meta.put("java_vendor", System.getProperty("java.vendor", "unknown"));
        meta.put("git_commit", gitCommitShort());
        return meta;
    }

    private static long totalRamMb() {
        var osBean = ManagementFactory.getOperatingSystemMXBean();
        if (osBean instanceof com.sun.management.OperatingSystemMXBean sunBean) {
            return sunBean.getTotalMemorySize() / (1024L * 1024L);
        }
        return Runtime.getRuntime().maxMemory() / (1024L * 1024L);
    }

    private static String gitCommitShort() {
        try {
            Process proc = new ProcessBuilder("git", "rev-parse", "--short", "HEAD")
                    .redirectErrorStream(true).start();
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8))) {
                String line = reader.readLine();
                if (proc.waitFor(3, TimeUnit.SECONDS) && proc.exitValue() == 0 && line != null && !line.isBlank()) {
                    return line.trim();
                }
            }
        } catch (Exception ignored) {
        }
        return "unknown";
    }
}
