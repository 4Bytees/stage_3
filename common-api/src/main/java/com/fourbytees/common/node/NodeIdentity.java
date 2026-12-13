package com.fourbytees.common.node;

import com.fourbytees.common.config.Env;

import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.time.Instant;

public final class NodeIdentity {
    private final String nodeId;
    private final String hostname;
    private final String address;
    private final long pid;
    private final Instant startedAt;

    public NodeIdentity(String nodeId, String hostname, String address, long pid, Instant startedAt) {
        this.nodeId = nodeId;
        this.hostname = hostname;
        this.address = address;
        this.pid = pid;
        this.startedAt = startedAt;
    }

    public static NodeIdentity fromEnv() {
        String host = "unknown-host";
        String address = "unknown";
        try {
            InetAddress local = InetAddress.getLocalHost();
            host = local.getHostName();
            address = local.getHostAddress();
        } catch (Exception ignored) {
        }
        String id = Env.get("NODE_ID", host);
        long pid = ProcessHandle.current().pid();
        return new NodeIdentity(id, Env.get("NODE_HOSTNAME", host), Env.get("NODE_ADDRESS", address), pid, Instant.now());
    }

    public String nodeId() { return nodeId; }
    public String hostname() { return hostname; }
    public String address() { return address; }
    public long pid() { return pid; }
    public Instant startedAt() { return startedAt; }

    public long uptimeSeconds() {
        return Math.max(0L, Instant.now().getEpochSecond() - startedAt.getEpochSecond());
    }

    public static String javaRuntime() {
        return System.getProperty("java.version") + " (" + ManagementFactory.getRuntimeMXBean().getVmName() + ")";
    }
}
