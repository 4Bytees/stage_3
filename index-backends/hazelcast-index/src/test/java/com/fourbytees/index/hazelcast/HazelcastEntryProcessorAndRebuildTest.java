package com.fourbytees.index.hazelcast;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.BookMetadata;
import com.fourbytees.common.model.SearchResult;
import com.fourbytees.common.parser.BodyTokenizer;
import com.fourbytees.common.spi.IndexBackendFactory;
import com.fourbytees.common.spi.RebuildSession;
import com.fourbytees.common.spi.SearchBackend;
import com.hazelcast.map.IMap;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class HazelcastEntryProcessorAndRebuildTest {

    @Test
    void serviceLoaderDiscoversHazelcastBackendFactory() {
        boolean found = false;
        for (IndexBackendFactory factory : ServiceLoader.load(IndexBackendFactory.class)) {
            if (HazelcastIndexBackendFactory.NAME.equals(factory.name())
                    && factory instanceof HazelcastIndexBackendFactory) {
                found = true;
                break;
            }
        }
        assertTrue(found, "ServiceLoader must discover HazelcastIndexBackendFactory");
    }

    @Test
    void directEntryProcessorsAreIdempotentAndReturnExecutionMetadata() {
        try (HazelcastTestCluster cluster = new HazelcastTestCluster(1, 1)) {
            HazelcastIndexStore store = cluster.store(0);
            IMap<String, TermPostings> postings = store.postingsMap(store.activeGeneration());

            MutationReceipt r1 = postings.executeOnKey("galaxy", new UpsertPostingsEntryProcessor(101, 5));
            assertNotNull(r1);
            assertEquals("node-1", r1.ownerNodeId());
            assertNotEquals("unknown", r1.ownerMemberUuid());
            assertTrue(r1.partitionId() >= 0);
            assertEquals(0, r1.previousFrequency());
            assertEquals(5, r1.newFrequency());

            // Re-running with new frequency must OVERWRITE (not add 5 + 3 = 8)
            MutationReceipt r2 = postings.executeOnKey("galaxy", new UpsertPostingsEntryProcessor(101, 3));
            assertEquals(5, r2.previousFrequency());
            assertEquals(3, r2.newFrequency());
            assertEquals(3, postings.get("galaxy").frequencyOf(101));

            // Add a second book on the same term, then remove the first book
            postings.executeOnKey("galaxy", new UpsertPostingsEntryProcessor(202, 7));
            assertEquals(2, postings.get("galaxy").size());

            MutationReceipt rem1 = postings.executeOnKey("galaxy", new RemoveBookPostingsEntryProcessor(101));
            assertEquals(3, rem1.previousFrequency());
            assertEquals(0, rem1.newFrequency());
            assertEquals(1, postings.get("galaxy").size());
            assertEquals(7, postings.get("galaxy").frequencyOf(202));

            // Removing the last book on a term must delete the key from IMap (no orphan terms)
            postings.executeOnKey("galaxy", new RemoveBookPostingsEntryProcessor(202));
            assertNull(postings.get("galaxy"), "empty term entry must be removed from postings map");
            assertEquals(0, postings.size());
        }
    }

    @Test
    void concurrentInsertionsOfSharedTermsLoseZeroUpdates() throws Exception {
        try (HazelcastTestCluster cluster = new HazelcastTestCluster(1, 1)) {
            HazelcastIndexWriter writer = cluster.writer(0);
            SearchBackend reader = cluster.backends.get(0).reader();

            int bookCount = 40;
            ExecutorService pool = Executors.newFixedThreadPool(12);
            CountDownLatch startGate = new CountDownLatch(1);
            List<Callable<Void>> tasks = new ArrayList<>();

            for (int id = 1; id <= bookCount; id++) {
                final int bookId = id;
                tasks.add(() -> {
                    startGate.await(5, TimeUnit.SECONDS);
                    StringBuilder body = new StringBuilder(HazelcastTestCluster.alphaToken("unique", bookId)).append(' ');
                    // Each book repeats "sharedterm" exactly bookId times so ranking is deterministic
                    for (int k = 0; k < bookId; k++) {
                        body.append("sharedterm ");
                    }
                    if (bookId % 2 == 0) {
                        body.append("evenbook ");
                    }
                    Map<String, List<Integer>> postings = BodyTokenizer.tokenize(body.toString()).postings();
                    BookMetadata meta = new BookMetadata(bookId, "Title " + bookId, "Author " + (bookId % 5),
                            bookId % 2 == 0 ? "en" : "es", 1900 + bookId);
                    writer.saveBookIndex(meta, postings);
                    return null;
                });
            }

            List<Future<Void>> futures = new ArrayList<>();
            for (Callable<Void> t : tasks) {
                futures.add(pool.submit(t));
            }
            startGate.countDown();
            for (Future<Void> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }
            pool.shutdownNow();

            assertEquals(bookCount, writer.indexedBooksCount());

            SearchResult allShared = reader.search("sharedterm", null, null, null, 0, 100);
            assertEquals(bookCount, allShared.total());
            assertEquals(bookCount, allShared.books().size());
            // Highest frequency is bookId=40, lowest is bookId=1
            assertEquals(40, allShared.books().get(0).getBook_id());
            assertEquals(1, allShared.books().get(bookCount - 1).getBook_id());

            SearchResult evenOnly = reader.search("evenbook", null, null, null, 0, 100);
            assertEquals(bookCount / 2, evenOnly.total());
        }
    }

    @Test
    void reindexingSameBookOverwritesFrequenciesAndRemovesDroppedTermsAndFacets() throws Exception {
        try (HazelcastTestCluster cluster = new HazelcastTestCluster(1, 1)) {
            HazelcastIndexWriter writer = cluster.writer(0);
            SearchBackend reader = cluster.backends.get(0).reader();
            HazelcastIndexStore store = cluster.store(0);

            writer.saveBookIndex(
                    new BookMetadata(42, "Draft v1", "Jane Roe", "fr", 1880),
                    BodyTokenizer.tokenize("castle castle castle dragon knight").postings()
            );
            assertEquals(1, writer.indexedBooksCount());
            assertEquals(3, store.termsCount());
            assertEquals(List.of("fr"), reader.availableLanguages());
            assertEquals(List.of(1880), reader.availableYears());

            // Re-index book 42: "castle" drops from freq 3 -> 1, "dragon" & "knight" disappear, "wizard" added,
            // language changes fr -> en, year changes 1880 -> 1895.
            HazelcastIndexWriter.BookMutationSummary summary = writer.upsertBook(
                    new BookMetadata(42, "Final Edition", "Jane Roe", "en", 1895),
                    BodyTokenizer.tokenize("castle wizard wizard").postings()
            );

            assertEquals(2, summary.termsUpserted());
            assertEquals(2, summary.staleTermsRemoved());
            assertFalse(summary.partitionsTouched().isEmpty());
            assertTrue(summary.mutationsByOwnerNode().containsKey("node-1"));

            // Add book 43 with "castle" x 2; if book 42 had duplicated frequencies (3+1=4), 42 would beat 43.
            // Because re-indexing is idempotent (freq=1), book 43 (freq=2) MUST rank ahead of book 42 (freq=1).
            writer.saveBookIndex(
                    new BookMetadata(43, "Second Castle", "John Doe", "en", 1901),
                    BodyTokenizer.tokenize("castle castle").postings()
            );

            SearchResult castleRes = reader.search("castle", null, null, null, 0, 10);
            assertEquals(2, castleRes.total());
            assertEquals(43, castleRes.books().get(0).getBook_id());
            assertEquals(42, castleRes.books().get(1).getBook_id());
            assertEquals("Final Edition", castleRes.books().get(1).getTitle());

            assertEquals(0, reader.search("dragon", null, null, null, 0, 10).total(), "dropped term must be gone");
            assertEquals(0, reader.search("knight", null, null, null, 0, 10).total(), "dropped term must be gone");
            assertEquals(2, store.termsCount(), "only 'castle' and 'wizard' should remain");
        }
    }

    @Test
    void deleteBookAndRebuildSessionLeaveZeroResidueAndPreserveConcurrentReads() throws Exception {
        try (HazelcastTestCluster cluster = new HazelcastTestCluster(1, 1)) {
            HazelcastIndexWriter writer = cluster.writer(0);
            SearchBackend reader = cluster.backends.get(0).reader();
            HazelcastIndexStore store = cluster.store(0);

            writer.saveBookIndex(
                    new BookMetadata(1, "Alpha Book", "Alice", "en", 1999),
                    BodyTokenizer.tokenize("alpha common").postings()
            );
            writer.saveBookIndex(
                    new BookMetadata(2, "Beta Book", "Bob", "de", 2005),
                    BodyTokenizer.tokenize("beta common").postings()
            );
            assertEquals(2, writer.indexedBooksCount());
            assertEquals(3, store.termsCount()); // alpha, beta, common

            // Delete book 1 cleanly
            writer.deleteBook(1);
            assertEquals(1, writer.indexedBooksCount());
            assertEquals(2, store.termsCount(), "orphan term 'alpha' must be deleted");
            assertEquals(0, reader.search("alpha", null, null, null, 0, 10).total());
            assertEquals(List.of("de"), reader.availableLanguages());
            assertEquals(List.of(2005), reader.availableYears());

            // Start a RebuildSession, populate new data, verify live reader STILL sees book 2 before commit
            RebuildSession rebuild = writer.beginRebuild();
            rebuild.saveBookIndex(
                    new BookMetadata(10, "Rebuilt Ten", "Carol", "es", 2020),
                    BodyTokenizer.tokenize("rebuiltfresh").postings()
            );
            assertEquals(1, reader.search("beta", null, null, null, 0, 10).total(),
                    "live index must remain readable and uncorrupted while RebuildSession is staging");
            assertEquals(0, reader.search("rebuiltfresh", null, null, null, 0, 10).total(),
                    "staging data must not leak before commit");

            rebuild.commit();

            // After commit, old generation is gone and only book 10 exists
            assertEquals(1, writer.indexedBooksCount());
            assertEquals(1, store.termsCount());
            assertEquals(0, reader.search("beta", null, null, null, 0, 10).total());
            assertEquals(1, reader.search("rebuiltfresh", null, null, null, 0, 10).total());
            assertEquals(List.of("es"), reader.availableLanguages());
            assertEquals(List.of(2020), reader.availableYears());

            // Aborted RebuildSession must leave active generation untouched
            RebuildSession aborted = writer.beginRebuild();
            aborted.saveBookIndex(
                    new BookMetadata(99, "Discarded", "Nobody", "it", 1950),
                    BodyTokenizer.tokenize("discardedterm").postings()
            );
            aborted.abort();

            assertEquals(1, writer.indexedBooksCount());
            assertEquals(0, reader.search("discardedterm", null, null, null, 0, 10).total());
            assertEquals(1, reader.search("rebuiltfresh", null, null, null, 0, 10).total());
            assertEquals(Set.of("es"), Set.copyOf(reader.availableLanguages()));
        }
    }

    @Test
    void configRejectsInvalidBackupCountOrMinMembers() {
        assertThrows(IllegalArgumentException.class, () -> new HazelcastIndexConfig("hz-idx", 0, 1, true, true));
        assertThrows(IllegalArgumentException.class, () -> new HazelcastIndexConfig("hz-idx", -1, 1, true, true));
        assertThrows(IllegalArgumentException.class, () -> new HazelcastIndexConfig("hz-idx", 1, 0, true, true));
        HazelcastIndexConfig cfg = new HazelcastIndexConfig("  ", 2, 1, true, true);
        assertEquals(HazelcastIndexConfig.DEFAULT_MAP_PREFIX, cfg.mapPrefix());
        assertEquals(2, cfg.backupCount());
    }

    @Test
    void criticalPartitionLossDegradesReadinessUntilCleanRebuildRecovers() throws Exception {
        try (HazelcastTestCluster cluster = new HazelcastTestCluster(1, 1)) {
            HazelcastIndexWriter writer = cluster.writer(0);
            SearchBackend reader = cluster.backends.get(0).reader();
            HazelcastIndexDiagnostics diag = cluster.diagnostics(0);

            assertTrue(reader.isHealthy());

            // Replica 0 lost while backupCount=1 -> backup promoted with zero data loss; readiness stays healthy
            diag.handlePartitionLost(7, 0, false, "test-member");
            assertEquals(1L, diag.backupPromotionsCount());
            assertEquals(0L, diag.partitionLostCount());
            assertTrue(reader.isHealthy());

            // lostBackupCount >= backupCount -> real data loss; readiness MUST flip to unhealthy (503)
            diag.handlePartitionLost(7, 1, false, "test-member");
            assertEquals(1L, diag.partitionLostCount());
            assertEquals(1L, diag.criticalPartitionLostCount());
            assertFalse(reader.isHealthy(), "critical partition loss must mark backend unhealthy");

            // Full clean rebuild restores readiness
            RebuildSession session = writer.beginRebuild();
            session.saveBookIndex(
                    new BookMetadata(500, "Recovered Book", "Author", "en", 2024),
                    BodyTokenizer.tokenize("recovered").postings()
            );
            session.commit();

            assertEquals(0L, diag.criticalPartitionLostCount());
            assertTrue(reader.isHealthy(), "clean rebuild must restore readiness after critical partition loss");
            assertEquals(1, reader.search("recovered", null, null, null, 0, 10).total());
        }
    }

    @Test
    void rebuildOnOneNodeClearsCriticalPartitionLossAcrossAllClusterPeers() throws Exception {
        try (HazelcastTestCluster cluster = new HazelcastTestCluster(2, 1)) {
            HazelcastIndexWriter writerNode0 = cluster.writer(0);
            SearchBackend readerNode0 = cluster.backends.get(0).reader();
            SearchBackend readerNode1 = cluster.backends.get(1).reader();
            HazelcastIndexDiagnostics diag0 = cluster.diagnostics(0);
            HazelcastIndexDiagnostics diag1 = cluster.diagnostics(1);

            assertTrue(readerNode0.isHealthy());
            assertTrue(readerNode1.isHealthy());

            // Simulate critical partition loss observed by both cluster members
            diag0.handlePartitionLost(11, 1, false, "peer-loss");
            diag1.handlePartitionLost(11, 1, false, "peer-loss");
            assertFalse(readerNode0.isHealthy());
            assertFalse(readerNode1.isHealthy());

            // Clean rebuild executed ONLY on node 0 must restore readiness on node 1 too via global rebuild-epoch
            RebuildSession session = writerNode0.beginRebuild();
            session.saveBookIndex(
                    new BookMetadata(701, "Cluster Recovered", "Author", "es", 2025),
                    BodyTokenizer.tokenize("clusterrecovered").postings()
            );
            session.commit();

            assertEquals(0L, diag0.criticalPartitionLostCount());
            assertEquals(0L, diag1.criticalPartitionLostCount());
            assertTrue(readerNode0.isHealthy(), "coordinator node must recover readiness");
            assertTrue(readerNode1.isHealthy(), "peer search node must recover readiness automatically via global rebuild epoch");
            assertEquals(1, readerNode1.search("clusterrecovered", null, null, null, 0, 10).total());
        }
    }

    @Test
    void deferredGenerationSwapKeepsConcurrentReadersCleanAndFacetRollbackPreventsDrift() throws Exception {
        try (HazelcastTestCluster cluster = new HazelcastTestCluster(1, 1)) {
            HazelcastIndexStore store = cluster.store(0);
            HazelcastIndexDiagnostics diag = cluster.diagnostics(0);
            SearchBackend reader = cluster.backends.get(0).reader();

            // Verify facet rollback on simulated booksMap commit failure + idempotent retry
            try (HazelcastIndexWriter writer = new HazelcastIndexWriter("node-1", store, diag, 300L)) {
                writer.saveBookIndex(
                        new BookMetadata(1, "Base", "Alice", "en", 1990),
                        BodyTokenizer.tokenize("stellar orbit").postings()
                );
                long gen = store.activeGeneration();
                IMap<String, Integer> langs = store.languagesMap(gen);
                IMap<Integer, Integer> years = store.yearsMap(gen);
                assertEquals(1, langs.get("en"));
                assertEquals(1, years.get(1990));

                // Simulate failure right when committing booksMap metadata: facet deltas MUST roll back cleanly
                StoredBook prev = store.booksMap(gen).get(1);
                BookMetadata updated = new BookMetadata(1, "Updated", "Alice", "fr", 2001);
                assertThrows(RuntimeException.class, () ->
                        HazelcastIndexWriter.applyFacetsWithRollback(langs, years, prev, updated, () -> {
                            throw new RuntimeException("simulated booksMap write failure");
                        }));
                assertEquals(1, langs.get("en"), "rollback must restore previous language refcount");
                assertNull(langs.get("fr"), "rollback must remove incremented new language refcount");
                assertEquals(1, years.get(1990), "rollback must restore previous year refcount");
                assertNull(years.get(2001), "rollback must remove incremented new year refcount");

                // Subsequent retry succeeds cleanly with exact facets
                writer.saveBookIndex(updated, BodyTokenizer.tokenize("stellar comet").postings());
                assertEquals(List.of("fr"), reader.availableLanguages());
                assertEquals(List.of(2001), reader.availableYears());

                // Concurrent readers during multiple generation swaps must encounter zero errors and zero empty facets
                java.util.concurrent.atomic.AtomicBoolean stop = new java.util.concurrent.atomic.AtomicBoolean(false);
                java.util.concurrent.atomic.AtomicReference<Throwable> readerError = new java.util.concurrent.atomic.AtomicReference<>();
                ExecutorService readers = Executors.newFixedThreadPool(4);
                List<Future<?>> futures = new ArrayList<>();
                for (int r = 0; r < 4; r++) {
                    futures.add(readers.submit(() -> {
                        try {
                            while (!stop.get()) {
                                SearchResult sr = reader.search("stellar", null, null, null, 0, 10);
                                assertEquals(1, sr.total());
                                assertTrue(reader.getBookById(1).isPresent());
                                assertEquals(List.of("fr"), reader.availableLanguages());
                                assertEquals(List.of(2001), reader.availableYears());
                            }
                        } catch (Throwable t) {
                            readerError.compareAndSet(null, t);
                        }
                    }));
                }

                try {
                    for (int cycle = 0; cycle < 3; cycle++) {
                        RebuildSession s = writer.beginRebuild();
                        s.saveBookIndex(updated, BodyTokenizer.tokenize("stellar comet").postings());
                        s.commit();
                        Thread.sleep(50L);
                    }
                } finally {
                    stop.set(true);
                    for (Future<?> f : futures) {
                        f.get(5, TimeUnit.SECONDS);
                    }
                    readers.shutdownNow();
                }
                assertNull(readerError.get(), "concurrent readers must not fail during generation swap: " + readerError.get());
            }
        }
    }

    @Test
    void awaitReceiptsFailsFastWithStorageExceptionAndCancelsStalledStages() {
        // Arrange
        CompletableFuture<Map<String, MutationReceipt>> stalled = new CompletableFuture<>();
        List<CompletableFuture<Map<String, MutationReceipt>>> stages = List.of(stalled);

        // Act
        long t0 = System.nanoTime();
        StorageException ex = assertThrows(StorageException.class,
                () -> HazelcastIndexWriter.awaitReceipts(stages, 1, 25L));
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);

        // Assert
        assertTrue(ex.getMessage().contains("timed out"));
        assertTrue(stalled.isCancelled(), "stalled stage must be cancelled on timeout");
        assertTrue(elapsedMs < 1_000L, "timeout must trigger in milliseconds, took " + elapsedMs + " ms");
    }

    @Test
    void writerRejectsTimeoutOutOfLockLeaseBounds() {
        // Arrange
        try (HazelcastTestCluster cluster = new HazelcastTestCluster(1, 1)) {
            HazelcastIndexStore store = cluster.store(0);
            HazelcastIndexDiagnostics diag = cluster.diagnostics(0);

            // Act & Assert
            assertThrows(IllegalArgumentException.class,
                    () -> new HazelcastIndexWriter("node-1", store, diag, 0L, 0L));
            assertThrows(IllegalArgumentException.class,
                    () -> new HazelcastIndexWriter("node-1", store, diag, 0L, HazelcastIndexWriter.BOOK_LOCK_LEASE_MS));
        }
    }

    @Test
    void searchPaginationWithPositiveOffsetAndMaxIntLimitDoesNotOverflow() throws Exception {
        // Arrange
        try (HazelcastTestCluster cluster = new HazelcastTestCluster(1, 1)) {
            HazelcastIndexWriter writer = cluster.writer(0);
            SearchBackend reader = cluster.backends.get(0).reader();
            for (int id = 1; id <= 3; id++) {
                writer.saveBookIndex(
                        new BookMetadata(id, "Book " + id, "Author", "en", 2020),
                        BodyTokenizer.tokenize("overflowguard").postings());
            }

            // Act
            SearchResult page = reader.search("overflowguard", null, null, null, 1, Integer.MAX_VALUE);

            // Assert
            assertEquals(3, page.total());
            assertEquals(2, page.books().size());
        }
    }
}
