package com.fourbytees.index.hazelcast;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.BookMetadata;
import com.fourbytees.common.model.SearchResult;
import com.fourbytees.common.parser.BodyTokenizer;
import com.fourbytees.common.spi.SearchBackend;
import com.hazelcast.config.MapConfig;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 3-node embedded Hazelcast cluster integration test verifying immediate cross-node visibility,
 * partition distribution across all members, remote vs. local partition read counters, and readiness.
 */
class HazelcastMultiNodeClusterTest {

    @Test
    void threeNodeClusterSharesIndexImmediatelyDistributesPartitionsAndTracksRemoteReads() throws Exception {
        try (HazelcastTestCluster cluster = new HazelcastTestCluster(3, 1, 3)) {
            HazelcastIndexWriter writer1 = cluster.writer(0);
            SearchBackend reader1 = cluster.backends.get(0).reader();
            SearchBackend reader2 = cluster.backends.get(1).reader();
            SearchBackend reader3 = cluster.backends.get(2).reader();

            HazelcastIndexDiagnostics diag1 = cluster.diagnostics(0);
            HazelcastIndexDiagnostics diag2 = cluster.diagnostics(1);

            String postingsMapName = cluster.store(0).postingsMap(cluster.store(0).activeGeneration()).getName();
            MapConfig resolvedConfig = cluster.instances.get(0).getConfig().findMapConfig(postingsMapName);
            assertEquals(1, resolvedConfig.getBackupCount());
            assertEquals(0, resolvedConfig.getAsyncBackupCount());
            assertEquals(0, cluster.instances.get(0).getConfig().getCPSubsystemConfig().getCPMemberCount());

            assertTrue(reader1.isHealthy());
            assertTrue(reader2.isHealthy());
            assertTrue(reader3.isHealthy());

            Map<String, Integer> dist = diag1.primaryPartitionsByMember();
            assertEquals(3, dist.size());
            int sum = 0;
            for (String node : List.of("node-1", "node-2", "node-3")) {
                int owned = dist.getOrDefault(node, 0);
                assertTrue(owned > 0, node + " should own primary partitions, got " + owned);
                sum += owned;
            }
            assertEquals(diag1.checkReadiness().totalPartitions(), sum);

            StringBuilder vocab = new StringBuilder();
            for (int w = 0; w < 180; w++) {
                vocab.append(HazelcastTestCluster.alphaToken("termalpha", w)).append(' ');
            }
            HazelcastIndexWriter.BookMutationSummary mutation = writer1.upsertBook(
                    new BookMetadata(1342, "Pride and Prejudice", "Jane Austen", "en", 1813),
                    BodyTokenizer.tokenize(vocab.toString()).postings()
            );
            long version = cluster.coordinations.get(0).indexVersion().increment();

            assertEquals(3, mutation.mutationsByOwnerNode().size(),
                    "180 distinct terms should execute EntryProcessor mutations across all 3 cluster members");

            assertEquals(version, reader2.servedVersion());
            assertEquals(version, reader3.servedVersion());
            assertTrue(reader2.getBookById(1342).isPresent());
            assertTrue(reader3.getBookById(1342).isPresent());
            assertEquals(List.of("en"), reader2.availableLanguages());
            assertEquals(List.of(1813), reader3.availableYears());

            for (int w = 0; w < 90; w++) {
                String term = HazelcastTestCluster.alphaToken("termalpha", w);
                SearchResult r2 = reader2.search(term, null, null, null, 0, 10);
                SearchResult r3 = reader3.search(term, null, null, null, 0, 10);
                assertEquals(1, r2.total());
                assertEquals(1342, r2.books().get(0).getBook_id());
                assertEquals(1, r3.total());
            }

            assertTrue(diag2.remoteReads() > 0, "node-2 must record remote partition reads");
            assertTrue(diag2.localReads() > 0, "node-2 must record local partition reads");
            assertEquals(90L, diag2.localReads() + diag2.remoteReads());
            assertTrue(diag2.remoteReadRatio() > 0.2 && diag2.remoteReadRatio() < 0.95,
                    "unexpected remoteReadRatio: " + diag2.remoteReadRatio());

            Map<String, Object> snap = diag2.snapshot();
            assertEquals("hazelcast", snap.get("backend"));
            assertEquals(1, snap.get("backupCount"));
            assertEquals(1, snap.get("booksIndexed"));
            assertEquals(180, snap.get("termsIndexed"));
            assertEquals(1L, snap.get("indexVersion"));
            assertEquals(0L, snap.get("partitionLostCount"));

            cluster.instances.get(2).shutdown();
            assertFalse(reader3.isHealthy(), "stopped member must report unhealthy");
            assertThrows(StorageException.class, reader3::servedVersion,
                    "stopped member must throw StorageException instead of returning -1");
            assertThrows(StorageException.class, () -> cluster.store(2).booksCount(),
                    "stopped store must throw StorageException instead of returning 0");
            assertFalse(reader1.isHealthy(), "with minClusterMembers=3, 2-member cluster must report not ready");
            assertTrue(diag1.checkReadiness().reasons().stream()
                    .anyMatch(r -> r.contains("minClusterMembers")), "reasons should report minClusterMembers");
        }
    }
}
