package com.fourbytees.worker;

import com.fourbytees.common.coord.hz.HazelcastCoordination;
import com.fourbytees.common.coord.hz.HazelcastNode;
import com.fourbytees.common.coord.hz.HazelcastSettings;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.ingestion.source.BookSource;
import com.fourbytees.worker.config.WorkerConfig;
import com.google.gson.Gson;
import com.hazelcast.core.HazelcastInstance;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class HazelcastWorkerHttpTest {

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static final class NoopJms extends JmsSupplier {
        NoopJms() {
            super("tcp://127.0.0.1:1");
        }

        @Override
        public synchronized javax.jms.Connection connection() throws javax.jms.JMSException {
            throw new javax.jms.JMSException("No broker required for HTTP integration test");
        }

        @Override
        public javax.jms.Connection openDedicatedConnection() throws javax.jms.JMSException {
            throw new javax.jms.JMSException("No broker required for HTTP integration test");
        }

        @Override
        public boolean isAvailable() {
            return true;
        }

        @Override
        public Sender sender() {
            return (queue, payload, persistent) -> {
            };
        }

        @Override
        public synchronized void close() {
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void workerServesHazelcastIndexSearchReadyAndPartitionDiagnosticsWithoutRecompiling() throws Exception {
        String clusterName = "worker-http-hz-" + UUID.randomUUID().toString().substring(0, 8);
        int hzPort1 = freePort();
        int hzPort2 = freePort();
        int httpPort1 = freePort();
        int httpPort2 = freePort();

        List<String> seeds = List.of("127.0.0.1:" + hzPort1, "127.0.0.1:" + hzPort2);
        HazelcastInstance hz1 = HazelcastNode.start(new HazelcastSettings(
                clusterName, "w1", hzPort1, true, seeds, "tcp", "127.0.0.1", "127.0.0.1:" + hzPort1,
                1, 1, 5, 0, 1_000));
        HazelcastInstance hz2 = HazelcastNode.start(new HazelcastSettings(
                clusterName, "w2", hzPort2, true, seeds, "tcp", "127.0.0.1", "127.0.0.1:" + hzPort2,
                1, 1, 5, 0, 1_000));

        BookSource fakeSource = id -> new BookSource.Fetched(
                "Title: Book " + id + "\nAuthor: Test Author\nLanguage: English\nRelease Date: 1851\n",
                "whale ocean captain ahab whale");

        WorkerApp app1 = null;
        WorkerApp app2 = null;
        try {
            WorkerConfig cfg1 = new WorkerConfig(httpPort1, Set.of("crawl", "index"), "hazelcast", "hazelcast",
                    "./target/dl1", "vm://noop", 60_000, 3, true, true, 0L,
                    "worker-w1", "node-host-1", false, "localhost", 8500, "127.0.0.1", httpPort1);
            WorkerConfig cfg2 = new WorkerConfig(httpPort2, Set.of("search"), "hazelcast", "hazelcast",
                    "./target/dl2", "vm://noop", 60_000, 3, true, true, 0L,
                    "worker-w2", "node-host-2", false, "localhost", 8500, "127.0.0.1", httpPort2);

            app1 = new WorkerApp(cfg1, new NodeIdentity("w1", "w1", "127.0.0.1", 1L, Instant.now()),
                    new HazelcastCoordination(hz1), hz1, new NoopJms(), fakeSource);
            app2 = new WorkerApp(cfg2, new NodeIdentity("w2", "w2", "127.0.0.1", 2L, Instant.now()),
                    new HazelcastCoordination(hz2), hz2, new NoopJms(), fakeSource);

            app1.start();
            app2.start();

            HttpClient client = HttpClient.newHttpClient();
            Gson gson = new Gson();

            HttpResponse<String> indexOnlyReady = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort1 + "/ready")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(503, indexOnlyReady.statusCode(), indexOnlyReady.body());
            assertTrue(indexOnlyReady.body().contains("search role is not active"));

            HttpResponse<String> ingestList = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort1 + "/ingest/list")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, ingestList.statusCode(), ingestList.body());
            assertEquals("worker-w1", ingestList.headers().firstValue("X-Worker-Id").orElseThrow());
            assertEquals("node-host-1", ingestList.headers().firstValue("X-Node-Host").orElseThrow());

            app1.documents().saveIfAbsent(
                    2701,
                    "Title: Moby Dick\nAuthor: Herman Melville\nLanguage: English\nRelease Date: 1851\n",
                    "whale whale whale ocean Pequod captain",
                    "w1"
            );

            HttpResponse<String> idxResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort1 + "/internal/index/update/2701"))
                    .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(200, idxResp.statusCode(), idxResp.body());
            assertEquals("worker-w1", idxResp.headers().firstValue("X-Worker-Id").orElseThrow());
            assertEquals("node-host-1", idxResp.headers().firstValue("X-Node-Host").orElseThrow());
            assertEquals("1", idxResp.headers().firstValue("X-Served-Version").orElseThrow());

            HttpResponse<String> missingBookUpdate = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort1 + "/internal/index/update/999999"))
                    .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(404, missingBookUpdate.statusCode(), missingBookUpdate.body());

            HttpResponse<String> readyResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort2 + "/ready")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, readyResp.statusCode(), readyResp.body());
            Map<String, Object> readyJson = gson.fromJson(readyResp.body(), Map.class);
            assertEquals(Boolean.TRUE, readyJson.get("ready"));

            HttpResponse<String> whoamiResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort2 + "/whoami")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, whoamiResp.statusCode());
            Map<String, Object> whoamiJson = gson.fromJson(whoamiResp.body(), Map.class);
            assertEquals("hazelcast", whoamiJson.get("indexBackend"));

            HttpResponse<String> searchResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort2 + "/search?q=whale")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, searchResp.statusCode());
            assertEquals("worker-w2", searchResp.headers().firstValue("X-Worker-Id").orElseThrow());
            assertEquals("node-host-2", searchResp.headers().firstValue("X-Node-Host").orElseThrow());
            assertEquals("1", searchResp.headers().firstValue("X-Served-Version").orElseThrow());
            Map<String, Object> searchJson = gson.fromJson(searchResp.body(), Map.class);
            assertEquals(1.0, ((Number) searchJson.get("total")).doubleValue());
            assertEquals(Set.of("query", "filters", "total", "offset", "limit", "results"), searchJson.keySet());

            HttpResponse<String> emptySearchResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort2 + "/search?q=notpresent")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, emptySearchResp.statusCode(), emptySearchResp.body());
            Map<String, Object> emptySearchJson = gson.fromJson(emptySearchResp.body(), Map.class);
            assertEquals(0.0, ((Number) emptySearchJson.get("total")).doubleValue());

            HttpResponse<String> filtersResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort2 + "/search/filters")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, filtersResp.statusCode());
            assertEquals("1", filtersResp.headers().firstValue("X-Served-Version").orElseThrow());
            Map<String, Object> filtersJson = gson.fromJson(filtersResp.body(), Map.class);
            assertEquals(List.of("en"), filtersJson.get("languages"));

            HttpResponse<String> bookResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort2 + "/books/2701")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, bookResp.statusCode());
            assertEquals("worker-w2", bookResp.headers().firstValue("X-Worker-Id").orElseThrow());
            assertEquals("node-host-2", bookResp.headers().firstValue("X-Node-Host").orElseThrow());
            assertEquals("1", bookResp.headers().firstValue("X-Served-Version").orElseThrow());
            assertTrue(bookResp.body().contains("Moby Dick"));

            HttpResponse<String> clusterResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort2 + "/internal/cluster")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, clusterResp.statusCode());
            Map<String, Object> clusterJson = gson.fromJson(clusterResp.body(), Map.class);
            assertEquals(1.0, ((Number) clusterJson.get("indexBackupCount")).doubleValue());
            assertNotNull(clusterJson.get("indexPartitionsByMember"));

            HttpResponse<String> topologyResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort2 + "/internal/diagnostics/cluster"))
                    .GET().build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(200, topologyResp.statusCode(), topologyResp.body());
            Map<String, Object> topologyJson = gson.fromJson(topologyResp.body(), Map.class);
            assertEquals(271.0, ((Number) topologyJson.get("partition_count")).doubleValue());
            assertEquals(271.0, ((Number) topologyJson.get("backup_count")).doubleValue());
            assertEquals(0.0, ((Number) topologyJson.get("cp_member_count")).doubleValue());
            List<Map<String, Object>> topologyMembers = (List<Map<String, Object>>) topologyJson.get("members");
            assertEquals(2, topologyMembers.size());
            assertTrue(topologyMembers.stream().allMatch(member ->
                    member.containsKey("uuid") && member.containsKey("address")
                            && member.containsKey("partition_count") && member.containsKey("backup_count")));
            assertEquals(271.0, topologyMembers.stream()
                    .mapToDouble(member -> ((Number) member.get("partition_count")).doubleValue()).sum());
            assertEquals(271.0, topologyMembers.stream()
                    .mapToDouble(member -> ((Number) member.get("backup_count")).doubleValue()).sum());
            assertNotNull(topologyJson.get("roles"));
            assertNotNull(topologyJson.get("crawl_queue"));

            HttpResponse<String> diagResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort2 + "/internal/index/partitions")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, diagResp.statusCode(), diagResp.body());
            Map<String, Object> diagJson = gson.fromJson(diagResp.body(), Map.class);
            assertEquals("hazelcast", diagJson.get("backend"));
            assertEquals(1.0, ((Number) diagJson.get("backupCount")).doubleValue());
            assertEquals(1.0, ((Number) diagJson.get("booksIndexed")).doubleValue());
            assertNotNull(diagJson.get("partitionsByMember"));

            HttpResponse<String> rebuildResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort1 + "/internal/index/rebuild"))
                    .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(200, rebuildResp.statusCode(), rebuildResp.body());
            HttpResponse<String> postRebuildSearch = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort2 + "/search?q=whale")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, postRebuildSearch.statusCode());
            Map<String, Object> postRebuildJson = gson.fromJson(postRebuildSearch.body(), Map.class);
            assertEquals(1.0, ((Number) postRebuildJson.get("total")).doubleValue());

            hz2.shutdown();
            HttpResponse<String> notReadyResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort2 + "/ready")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(503, notReadyResp.statusCode(), notReadyResp.body());

            HttpResponse<String> failedSearchResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort2 + "/search?q=whale")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(503, failedSearchResp.statusCode(), failedSearchResp.body());
            assertTrue(failedSearchResp.body().contains("Service Unavailable"));
            assertFalse(failedSearchResp.body().contains("HazelcastInstanceNotActiveException"));

            hz1.shutdown();
            HttpResponse<String> failedUpdateResp = client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + httpPort1 + "/internal/index/update/2701"))
                    .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(503, failedUpdateResp.statusCode(), failedUpdateResp.body());
            assertTrue(failedUpdateResp.body().contains("Service Unavailable"));
            assertFalse(failedUpdateResp.body().contains("HazelcastInstanceNotActiveException"));
        } finally {
            if (app2 != null) app2.stop();
            if (app1 != null) app1.stop();
            if (hz2.getLifecycleService().isRunning()) hz2.getLifecycleService().terminate();
            if (hz1.getLifecycleService().isRunning()) hz1.getLifecycleService().terminate();
        }
    }
}
