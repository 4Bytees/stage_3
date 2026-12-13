package com.fourbytees.index.hazelcast;

import com.fourbytees.common.model.Book;
import com.fourbytees.common.model.BookMetadata;
import com.fourbytees.common.model.SearchResult;
import com.fourbytees.common.parser.BodyTokenizer;
import com.fourbytees.common.spi.SearchBackend;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Chaos / fault-tolerance test: indexes a full multi-book corpus on a 3-node cluster with synchronous
 * {@code backup-count = 1}, abruptly terminates ({@code terminate()}) 1 member, waits for rebalance,
 * and verifies zero partition loss, zero data loss, logged migration metrics, and restored readiness.
 */
class HazelcastChaosFailoverRebalanceTest {

    @Test
    void abruptNodeTerminationTriggersRebalanceWithZeroDataLossAndRestoresReadiness() throws Exception {
        try (HazelcastTestCluster cluster = new HazelcastTestCluster(3, 1, 1)) {
            HazelcastIndexWriter writer1 = cluster.writer(0);
            HazelcastIndexStore store1 = cluster.store(0);
            SearchBackend reader1 = cluster.backends.get(0).reader();
            SearchBackend reader2 = cluster.backends.get(1).reader();
            HazelcastIndexDiagnostics diag1 = cluster.diagnostics(0);
            HazelcastIndexDiagnostics diag2 = cluster.diagnostics(1);

            int bookCount = 25;
            for (int id = 1; id <= bookCount; id++) {
                StringBuilder body = new StringBuilder();
                for (int c = 0; c < id; c++) {
                    body.append("resilience ");
                }
                for (int t = 0; t < 20; t++) {
                    body.append(HazelcastTestCluster.alphaToken("bookword", id * 100 + t)).append(' ');
                }
                String lang = switch (id % 3) {
                    case 0 -> "en";
                    case 1 -> "es";
                    default -> "fr";
                };
                BookMetadata meta = new BookMetadata(id, "Chaos Book " + id, "Author " + (id % 4), lang, 1950 + id);
                writer1.saveBookIndex(meta, BodyTokenizer.tokenize(body.toString()).postings());
                cluster.coordinations.get(0).indexVersion().increment();
            }

            awaitHealthy(reader1, reader2, 10_000L);

            int baselineTerms = store1.termsCount();
            List<String> baselineLangs = reader1.availableLanguages();
            List<Integer> baselineYears = reader1.availableYears();
            SearchResult baselineResilience = reader1.search("resilience", null, null, null, 0, 100);
            assertEquals(bookCount, baselineResilience.total());

            Map<String, List<Integer>> baselinePerTermIds = new HashMap<>();
            for (int id = 1; id <= bookCount; id++) {
                String term = HazelcastTestCluster.alphaToken("bookword", id * 100 + 7);
                SearchResult sr = reader1.search(term, null, null, null, 0, 10);
                assertEquals(1, sr.total());
                baselinePerTermIds.put(term, sr.books().stream().map(Book::getBook_id).toList());
            }

            long migrationsBeforeCrash = diag1.migrationCount();

            cluster.instances.get(2).getLifecycleService().terminate();

            long deadline = System.currentTimeMillis() + 20_000L;
            while (System.currentTimeMillis() < deadline) {
                boolean twoMembers = cluster.instances.get(0).getCluster().getMembers().size() == 2
                        && cluster.instances.get(1).getCluster().getMembers().size() == 2;
                boolean rebalanced = diag1.migrationCount() > migrationsBeforeCrash
                        && reader1.isHealthy()
                        && reader2.isHealthy();
                if (twoMembers && rebalanced) {
                    break;
                }
                Thread.sleep(100L);
            }

            assertEquals(2, cluster.instances.get(0).getCluster().getMembers().size());
            assertTrue(reader1.isHealthy(), "node-1 readiness must recover after rebalance");
            assertTrue(reader2.isHealthy(), "node-2 readiness must recover after rebalance");

            assertTrue(diag1.migrationCount() > migrationsBeforeCrash,
                    "MigrationListener must record rebalance cycle after node crash");
            assertTrue(diag1.migratedReplicasCount() > 0,
                    "MigrationListener must record migrated partition replicas");
            assertTrue(diag1.lastRebalanceDurationMs() >= 0L);
            assertEquals(0L, diag1.partitionLostCount(), "backup-count=1 must prevent any partition loss on 1-node crash");
            assertEquals(0L, diag2.partitionLostCount(), "backup-count=1 must prevent any partition loss on 1-node crash");
            assertEquals(0L, diag1.criticalPartitionLostCount());
            assertTrue(diag1.backupPromotionsCount() > 0, "backup replicas of crashed node-3 must be promoted cleanly");

            Map<String, Integer> distAfter = diag1.primaryPartitionsByMember();
            assertEquals(2, distAfter.size());
            assertTrue(distAfter.getOrDefault("node-1", 0) > 0);
            assertTrue(distAfter.getOrDefault("node-2", 0) > 0);
            assertEquals(diag1.checkReadiness().totalPartitions(),
                    distAfter.get("node-1") + distAfter.get("node-2"));

            assertEquals(bookCount, writer1.indexedBooksCount());
            assertEquals(baselineTerms, store1.termsCount());

            for (SearchBackend survivor : List.of(reader1, reader2)) {
                assertEquals(baselineLangs, survivor.availableLanguages());
                assertEquals(baselineYears, survivor.availableYears());
                for (int id = 1; id <= bookCount; id++) {
                    Book b = survivor.getBookById(id).orElseThrow();
                    assertEquals("Chaos Book " + id, b.getTitle());
                }

                SearchResult afterResilience = survivor.search("resilience", null, null, null, 0, 100);
                assertEquals(baselineResilience.total(), afterResilience.total());
                assertEquals(
                        baselineResilience.books().stream().map(Book::getBook_id).toList(),
                        afterResilience.books().stream().map(Book::getBook_id).toList()
                );

                for (Map.Entry<String, List<Integer>> entry : baselinePerTermIds.entrySet()) {
                    SearchResult sr = survivor.search(entry.getKey(), null, null, null, 0, 10);
                    assertEquals(entry.getValue(), sr.books().stream().map(Book::getBook_id).toList(),
                            "post-crash query mismatch for " + entry.getKey());
                }
            }
        }
    }

    private static void awaitHealthy(SearchBackend r1, SearchBackend r2, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (r1.isHealthy() && r2.isHealthy()) {
                return;
            }
            Thread.sleep(50L);
        }
        fail("Cluster did not reach healthy state within " + timeoutMs + "ms");
    }
}
