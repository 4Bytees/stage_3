package com.fourbytees.worker;

import com.fourbytees.common.coord.memory.InMemoryCoordination;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.ingestion.source.BookSource;
import com.fourbytees.worker.config.WorkerConfig;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerConsulLifecycleTest {
    @TempDir
    Path tempDir;

    @Test
    void consulLifecycleFollowsHotSearchRoleToggleIncludingCrawlOnlyStartup() throws Exception {
        List<String> consulCalls = new CopyOnWriteArrayList<>();
        HttpServer mockConsul = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockConsul.createContext("/", exchange -> {
            consulCalls.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getRawPath());
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        mockConsul.start();

        int httpPort = freePort();
        int consulPort = mockConsul.getAddress().getPort();
        String oldDbPath = System.getProperty("SQLITE_DB_PATH");
        System.setProperty("SQLITE_DB_PATH", tempDir.resolve("toggle-index.db").toString());

        WorkerApp app = null;
        try {
            WorkerConfig config = new WorkerConfig(httpPort, Set.of("crawl", "index"), "local-sqlite", "hazelcast",
                    tempDir.resolve("datalake").toString(), "vm://noop", 60_000, 3,
                    false, true, 0L, "worker-toggle-1", "node-toggle",
                    true, "127.0.0.1", consulPort, "127.0.0.1", httpPort);
            app = new WorkerApp(config, new NodeIdentity("node-toggle", "node-toggle", "127.0.0.1",
                    1L, Instant.now()), new InMemoryCoordination(), null, new NoopJms(),
                    id -> new BookSource.Fetched("", ""), 150L);
            app.start();

            // Worker started as [crawl, index] must NOT register in Consul as search-worker
            assertFalse(app.isConsulRegistered());
            assertTrue(consulCalls.isEmpty(), "non-search startup must not register in Consul, got: " + consulCalls);

            HttpClient client = HttpClient.newHttpClient();
            // Hot-enable search role -> must register immediately in Consul
            HttpResponse<String> enableSearch = putRoles(client, httpPort, "{\"roles\":[\"search\"]}");
            assertEquals(200, enableSearch.statusCode(), enableSearch.body());
            assertTrue(app.isConsulRegistered());
            assertEquals(List.of("PUT /v1/agent/service/register"), consulCalls);

            // Hot-disable search role -> must deregister cleanly from Consul
            HttpResponse<String> disableSearch = putRoles(client, httpPort, "{\"roles\":[\"crawl\",\"index\"]}");
            assertEquals(200, disableSearch.statusCode(), disableSearch.body());
            assertFalse(app.isConsulRegistered());
            assertEquals(List.of(
                    "PUT /v1/agent/service/register",
                    "PUT /v1/agent/service/deregister/worker-toggle-1"
            ), consulCalls);

            // Re-enable search role -> must re-register cleanly in Consul
            HttpResponse<String> reEnableSearch = putRoles(client, httpPort, "{\"roles\":[\"search\"]}");
            assertEquals(200, reEnableSearch.statusCode(), reEnableSearch.body());
            assertTrue(app.isConsulRegistered());
            assertEquals(List.of(
                    "PUT /v1/agent/service/register",
                    "PUT /v1/agent/service/deregister/worker-toggle-1",
                    "PUT /v1/agent/service/register"
            ), consulCalls);
        } finally {
            if (app != null) app.stop();
            mockConsul.stop(0);
            if (oldDbPath == null) System.clearProperty("SQLITE_DB_PATH");
            else System.setProperty("SQLITE_DB_PATH", oldDbPath);
        }
    }

    @Test
    void workerStartsPublishLoopAndRecoversConsulRegistrationAfterInitialOutage() throws Exception {
        AtomicInteger registerAttempts = new AtomicInteger();
        HttpServer mockConsul = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockConsul.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getRawPath();
            if (path.endsWith("/register")) {
                int attempt = registerAttempts.incrementAndGet();
                // Fail initial 3 startup retries with 503, then succeed when background reconciler retries
                int status = attempt <= 3 ? 503 : 200;
                exchange.sendResponseHeaders(status, -1);
            } else {
                exchange.sendResponseHeaders(200, -1);
            }
            exchange.close();
        });
        mockConsul.start();

        int httpPort = freePort();
        int consulPort = mockConsul.getAddress().getPort();
        String oldDbPath = System.getProperty("SQLITE_DB_PATH");
        String oldPublish = System.getProperty("PUBLISH_INTERVAL_MS");
        System.setProperty("SQLITE_DB_PATH", tempDir.resolve("resilient-index.db").toString());
        System.setProperty("PUBLISH_INTERVAL_MS", "60000");

        WorkerApp app = null;
        try {
            WorkerConfig config = new WorkerConfig(httpPort, Set.of("search"), "local-sqlite", "hazelcast",
                    tempDir.resolve("datalake2").toString(), "vm://noop", 60_000, 3,
                    false, true, 0L, "worker-resilient-1", "node-resilient",
                    true, "127.0.0.1", consulPort, "127.0.0.1", httpPort);
            app = new WorkerApp(config, new NodeIdentity("node-resilient", "node-resilient", "127.0.0.1",
                    1L, Instant.now()), new InMemoryCoordination(), null, new NoopJms(),
                    id -> new BookSource.Fetched("", ""), 150L);
            app.start();

            // publishLoop must start even when Consul failed all initial startup attempts
            assertTrue(app.isPublishLoopActive(), "publishLoop must be active despite initial Consul outage");

            long deadline = System.currentTimeMillis() + 5_000L;
            while (!app.isConsulRegistered() && System.currentTimeMillis() < deadline) {
                Thread.sleep(50L);
            }
            assertTrue(app.isConsulRegistered(), "background reconciler should complete registration once Consul recovers");
            assertTrue(registerAttempts.get() >= 4, "expected initial retries + background recovery attempt");
        } finally {
            if (app != null) app.stop();
            mockConsul.stop(0);
            if (oldDbPath == null) System.clearProperty("SQLITE_DB_PATH");
            else System.setProperty("SQLITE_DB_PATH", oldDbPath);
            if (oldPublish == null) System.clearProperty("PUBLISH_INTERVAL_MS");
            else System.setProperty("PUBLISH_INTERVAL_MS", oldPublish);
        }
    }

    @Test
    void workerReRegistersAfterConsulReturns404OnDeregister() throws Exception {
        // Arrange
        List<String> consulCalls = new CopyOnWriteArrayList<>();
        HttpServer mockConsul = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockConsul.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getRawPath();
            consulCalls.add(exchange.getRequestMethod() + " " + path);
            int status = path.contains("/deregister/") ? 404 : 200;
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        });
        mockConsul.start();

        int httpPort = freePort();
        int consulPort = mockConsul.getAddress().getPort();
        String oldDbPath = System.getProperty("SQLITE_DB_PATH");
        System.setProperty("SQLITE_DB_PATH", tempDir.resolve("deregister-404.db").toString());

        WorkerApp app = null;
        try {
            WorkerConfig config = new WorkerConfig(httpPort, Set.of("search"), "local-sqlite", "hazelcast",
                    tempDir.resolve("datalake3").toString(), "vm://noop", 60_000, 3,
                    false, true, 0L, "worker-404-1", "node-404",
                    true, "127.0.0.1", consulPort, "127.0.0.1", httpPort);
            app = new WorkerApp(config, new NodeIdentity("node-404", "node-404", "127.0.0.1",
                    1L, Instant.now()), new InMemoryCoordination(), null, new NoopJms(),
                    id -> new BookSource.Fetched("", ""), 150L);
            app.start();
            assertTrue(app.isConsulRegistered());

            HttpClient client = HttpClient.newHttpClient();

            // Act: disable search while Consul returns 404 on deregister, then re-enable search
            assertEquals(200, putRoles(client, httpPort, "{\"roles\":[\"crawl\"]}").statusCode());
            assertFalse(app.isConsulRegistered(), "404 on deregister must clear consulRegistered state");

            assertEquals(200, putRoles(client, httpPort, "{\"roles\":[\"search\"]}").statusCode());

            // Assert
            assertTrue(app.isConsulRegistered(), "worker must re-register cleanly after 404 deregister");
            assertEquals(List.of(
                    "PUT /v1/agent/service/register",
                    "PUT /v1/agent/service/deregister/worker-404-1",
                    "PUT /v1/agent/service/register"
            ), consulCalls);
        } finally {
            if (app != null) app.stop();
            mockConsul.stop(0);
            if (oldDbPath == null) System.clearProperty("SQLITE_DB_PATH");
            else System.setProperty("SQLITE_DB_PATH", oldDbPath);
        }
    }

    private static HttpResponse<String> putRoles(HttpClient client, int port, String jsonBody) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/internal/roles"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(jsonBody))
                .build(), HttpResponse.BodyHandlers.ofString());
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static final class NoopJms extends JmsSupplier {
        private NoopJms() {
            super("tcp://127.0.0.1:1");
        }

        @Override
        public synchronized javax.jms.Connection connection() throws javax.jms.JMSException {
            throw new javax.jms.JMSException("No broker used in Consul lifecycle test");
        }

        @Override
        public javax.jms.Connection openDedicatedConnection() throws javax.jms.JMSException {
            throw new javax.jms.JMSException("No broker used in Consul lifecycle test");
        }

        @Override
        public Sender sender() {
            return (queue, payload, persistent) -> {};
        }

        @Override
        public synchronized void close() {
        }
    }
}
