package com.fourbytees.index.hazelcast;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.BookMetadata;
import com.fourbytees.common.spi.IndexWriter;
import com.fourbytees.common.spi.RebuildSession;
import com.hazelcast.map.IMap;
import com.hazelcast.partition.PartitionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Distributed {@link IndexWriter} for Design B.
 *
 * <p>Mutates term postings directly on primary partition owners (and synchronous backups) using
 * {@link UpsertPostingsEntryProcessor} and {@link RemoveBookPostingsEntryProcessor} without global
 * term locks or the Hazelcast CP subsystem.</p>
 */
public final class HazelcastIndexWriter implements IndexWriter, AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(HazelcastIndexWriter.class);
    static final long BOOK_LOCK_LEASE_MS = 60_000L;
    static final long DEFAULT_MUTATION_TIMEOUT_MS = 30_000L;
    static final long DEFAULT_GENERATION_GRACE_MS = 5_000L;

    public record BookMutationSummary(
            int bookId,
            long generation,
            int termsUpserted,
            int staleTermsRemoved,
            Set<Integer> partitionsTouched,
            Map<String, Integer> mutationsByOwnerNode,
            Map<String, String> memberUuidsByNode,
            long elapsedMs
    ) {}

    private final String localNodeId;
    private final HazelcastIndexStore store;
    private final HazelcastIndexDiagnostics diagnostics;
    private final long generationGraceMs;
    private final long mutationTimeoutMs;
    private final ScheduledExecutorService cleanupExecutor;

    public HazelcastIndexWriter(String localNodeId, HazelcastIndexStore store, HazelcastIndexDiagnostics diagnostics) {
        this(localNodeId, store, diagnostics, DEFAULT_GENERATION_GRACE_MS, DEFAULT_MUTATION_TIMEOUT_MS);
    }

    HazelcastIndexWriter(String localNodeId, HazelcastIndexStore store, HazelcastIndexDiagnostics diagnostics,
                         long generationGraceMs) {
        this(localNodeId, store, diagnostics, generationGraceMs, DEFAULT_MUTATION_TIMEOUT_MS);
    }

    HazelcastIndexWriter(String localNodeId, HazelcastIndexStore store, HazelcastIndexDiagnostics diagnostics,
                         long generationGraceMs, long mutationTimeoutMs) {
        if (mutationTimeoutMs <= 0L || mutationTimeoutMs >= BOOK_LOCK_LEASE_MS) {
            throw new IllegalArgumentException(
                    "Mutation timeout must be in (0, " + BOOK_LOCK_LEASE_MS + ") ms, got " + mutationTimeoutMs);
        }
        this.localNodeId = localNodeId;
        this.store = store;
        this.diagnostics = diagnostics;
        this.generationGraceMs = Math.max(0L, generationGraceMs);
        this.mutationTimeoutMs = mutationTimeoutMs;
        this.cleanupExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "hz-gen-cleanup-" + localNodeId);
            t.setDaemon(true);
            return t;
        });
    }

    @Override
    public void close() {
        cleanupExecutor.shutdownNow();
    }

    @Override
    public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) throws Exception {
        upsertBook(meta, postings);
    }

    /**
     * Indexes (or idempotently re-indexes) {@code meta} into the active generation and returns
     * detailed partition/member execution provenance.
     */
    public BookMutationSummary upsertBook(BookMetadata meta, Map<String, List<Integer>> postings) throws Exception {
        Objects.requireNonNull(meta, "BookMetadata must not be null");
        try {
            return writeBookToGeneration(store.activeGeneration(), meta, postings, true);
        } catch (StorageException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new StorageException("Hazelcast index upsert failed for book " + meta.bookId(), e);
        }
    }

    /**
     * Removes {@code bookId} and all of its postings/facets from the active generation cleanly,
     * deleting any term entry whose posting list becomes empty.
     */
    public BookMutationSummary deleteBook(int bookId) {
        long generation = store.activeGeneration();
        long t0 = System.nanoTime();
        IMap<Integer, StoredBook> booksMap = store.booksMap(generation);
        IMap<Integer, Set<String>> bookTermsMap = store.bookTermsMap(generation);
        IMap<String, TermPostings> postingsMap = store.postingsMap(generation);
        IMap<String, Integer> languagesMap = store.languagesMap(generation);
        IMap<Integer, Integer> yearsMap = store.yearsMap(generation);

        List<MutationReceipt> receipts = new ArrayList<>();
        booksMap.lock(bookId, BOOK_LOCK_LEASE_MS, TimeUnit.MILLISECONDS);
        try {
            StoredBook oldBook = booksMap.get(bookId);
            Set<String> oldTerms = bookTermsMap.get(bookId);
            if (oldTerms != null && !oldTerms.isEmpty()) {
                receipts.addAll(removeTermsPartitioned(postingsMap, bookId, oldTerms));
            }
            if (oldBook != null) {
                applyFacetsWithRollback(languagesMap, yearsMap, oldBook, null, () -> {
                    bookTermsMap.delete(bookId);
                    booksMap.delete(bookId);
                });
            } else {
                bookTermsMap.delete(bookId);
                booksMap.delete(bookId);
            }
        } catch (StorageException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new StorageException("Hazelcast index delete failed for book " + bookId, e);
        } finally {
            unlockQuietly(booksMap, bookId);
        }

        BookMutationSummary summary = summarize(bookId, generation, 0, receipts.size(), receipts, t0);
        log.info("HZ_INDEX_DELETE coordinatorNode={} bookId={} gen={} termsRemoved={} partitions={} ownerMutations={} elapsedMs={}",
                localNodeId, bookId, generation, summary.staleTermsRemoved(),
                summary.partitionsTouched().size(), summary.mutationsByOwnerNode(), summary.elapsedMs());
        return summary;
    }

    @Override
    public RebuildSession beginRebuild() {
        final long stagingGen = store.allocateNextGeneration();
        store.clearGeneration(stagingGen);
        final AtomicBoolean finished = new AtomicBoolean(false);
        log.info("HZ_INDEX_REBUILD_BEGIN coordinatorNode={} stagingGeneration={} activeGeneration={}",
                localNodeId, stagingGen, store.activeGeneration());

        return new RebuildSession() {
            @Override
            public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) throws Exception {
                if (finished.get()) {
                    throw new IllegalStateException("RebuildSession for generation " + stagingGen + " is already closed");
                }
                try {
                    writeBookToGeneration(stagingGen, meta, postings, true);
                } catch (StorageException e) {
                    throw e;
                } catch (RuntimeException e) {
                    throw new StorageException("Hazelcast rebuild upsert failed for book "
                            + (meta != null ? meta.bookId() : -1), e);
                }
            }

            @Override
            public void commit() {
                if (!finished.compareAndSet(false, true)) {
                    throw new IllegalStateException("RebuildSession for generation " + stagingGen + " was already finalized");
                }
                long previousGen = store.switchActiveGeneration(stagingGen);
                long rebuildEpoch = store.incrementRebuildEpoch();
                diagnostics.clearCriticalLossOnRebuild();
                log.info("HZ_INDEX_REBUILD_COMMIT coordinatorNode={} newActiveGeneration={} previousGeneration={} rebuildEpoch={} graceMs={}",
                        localNodeId, stagingGen, previousGen, rebuildEpoch, generationGraceMs);
                if (previousGen != stagingGen) {
                    scheduleGenerationDestroy(previousGen);
                }
            }

            @Override
            public void abort() {
                if (finished.compareAndSet(false, true)) {
                    log.warn("HZ_INDEX_REBUILD_ABORT coordinatorNode={} abortedGeneration={} activeGenerationRemains={}",
                            localNodeId, stagingGen, store.activeGeneration());
                    store.destroyGeneration(stagingGen);
                }
            }
        };
    }

    @Override
    public int indexedBooksCount() {
        return store.booksCount();
    }

    @Override
    public double sizeMb() {
        return store.sizeMb();
    }

    private BookMutationSummary writeBookToGeneration(long generation, BookMetadata meta,
                                                      Map<String, List<Integer>> postings,
                                                      boolean lockBook) {
        Objects.requireNonNull(meta, "BookMetadata must not be null");
        long t0 = System.nanoTime();
        int bookId = meta.bookId();

        Map<String, Integer> newTermFreqs = new HashMap<>();
        if (postings != null) {
            for (Map.Entry<String, List<Integer>> e : postings.entrySet()) {
                String term = e.getKey();
                List<Integer> positions = e.getValue();
                if (term != null && !term.isEmpty() && positions != null && !positions.isEmpty()) {
                    newTermFreqs.put(term, positions.size());
                }
            }
        }

        IMap<Integer, StoredBook> booksMap = store.booksMap(generation);
        IMap<Integer, Set<String>> bookTermsMap = store.bookTermsMap(generation);
        IMap<String, TermPostings> postingsMap = store.postingsMap(generation);
        IMap<String, Integer> languagesMap = store.languagesMap(generation);
        IMap<Integer, Integer> yearsMap = store.yearsMap(generation);

        List<MutationReceipt> allReceipts = new ArrayList<>(newTermFreqs.size());
        int staleRemovedCount = 0;

        if (lockBook) {
            booksMap.lock(bookId, BOOK_LOCK_LEASE_MS, TimeUnit.MILLISECONDS);
        }
        try {
            StoredBook previousBook = booksMap.get(bookId);
            Set<String> previousTerms = bookTermsMap.get(bookId);

            // Record union of old and new terms first so any mid-flight failure never leaves untracked orphan postings.
            Set<String> trackedTerms = new HashSet<>(newTermFreqs.keySet());
            if (previousTerms != null) {
                trackedTerms.addAll(previousTerms);
            }
            if (!trackedTerms.isEmpty()) {
                bookTermsMap.set(bookId, trackedTerms);
            }

            if (!newTermFreqs.isEmpty()) {
                allReceipts.addAll(upsertTermsPartitioned(postingsMap, bookId, newTermFreqs));
            }

            if (previousTerms != null && !previousTerms.isEmpty()) {
                Set<String> staleTerms = new HashSet<>();
                for (String oldTerm : previousTerms) {
                    if (!newTermFreqs.containsKey(oldTerm)) {
                        staleTerms.add(oldTerm);
                    }
                }
                if (!staleTerms.isEmpty()) {
                    staleRemovedCount = staleTerms.size();
                    allReceipts.addAll(removeTermsPartitioned(postingsMap, bookId, staleTerms));
                }
            }

            if (newTermFreqs.isEmpty()) {
                bookTermsMap.delete(bookId);
            } else {
                bookTermsMap.set(bookId, new HashSet<>(newTermFreqs.keySet()));
            }

            // Commit facet deltas and booksMap metadata together at the end: if any earlier posting mutation failed,
            // previousBook stays untouched in booksMap so retries remain 100% idempotent with zero facet refcount drift.
            StoredBook newStoredBook = StoredBook.fromMetadata(meta);
            applyFacetsWithRollback(languagesMap, yearsMap, previousBook, meta,
                    () -> booksMap.set(bookId, newStoredBook));
        } finally {
            if (lockBook) {
                unlockQuietly(booksMap, bookId);
            }
        }

        diagnostics.recordBookMutations(allReceipts);
        BookMutationSummary summary = summarize(bookId, generation, newTermFreqs.size(), staleRemovedCount, allReceipts, t0);
        log.info("HZ_INDEX_MUTATION coordinatorNode={} bookId={} gen={} termsUpserted={} staleTermsRemoved={} partitions={} ownerMutations={} ownerUuids={} elapsedMs={}",
                localNodeId, bookId, generation, summary.termsUpserted(), summary.staleTermsRemoved(),
                summary.partitionsTouched().size(), summary.mutationsByOwnerNode(), summary.memberUuidsByNode(),
                summary.elapsedMs());
        return summary;
    }

    private List<MutationReceipt> upsertTermsPartitioned(IMap<String, TermPostings> postingsMap,
                                                         int bookId,
                                                         Map<String, Integer> termFreqs) {
        PartitionService ps = store.hazelcast().getPartitionService();
        Map<Integer, Map<String, Integer>> byPartition = new HashMap<>();
        for (Map.Entry<String, Integer> entry : termFreqs.entrySet()) {
            int pid = ps.getPartition(entry.getKey()).getPartitionId();
            byPartition.computeIfAbsent(pid, k -> new HashMap<>()).put(entry.getKey(), entry.getValue());
        }

        List<CompletableFuture<Map<String, MutationReceipt>>> stages = new ArrayList<>(byPartition.size());
        for (Map<String, Integer> partitionFreqs : byPartition.values()) {
            Set<String> keys = new HashSet<>(partitionFreqs.keySet());
            UpsertPostingsEntryProcessor processor = new UpsertPostingsEntryProcessor(bookId, partitionFreqs);
            stages.add(postingsMap.submitToKeys(keys, processor).toCompletableFuture());
        }
        return awaitReceipts(stages, termFreqs.size(), mutationTimeoutMs);
    }

    private List<MutationReceipt> removeTermsPartitioned(IMap<String, TermPostings> postingsMap,
                                                         int bookId,
                                                         Set<String> staleTerms) {
        PartitionService ps = store.hazelcast().getPartitionService();
        Map<Integer, Set<String>> byPartition = new HashMap<>();
        for (String term : staleTerms) {
            int pid = ps.getPartition(term).getPartitionId();
            byPartition.computeIfAbsent(pid, k -> new HashSet<>()).add(term);
        }

        RemoveBookPostingsEntryProcessor remover = new RemoveBookPostingsEntryProcessor(bookId);
        List<CompletableFuture<Map<String, MutationReceipt>>> stages = new ArrayList<>(byPartition.size());
        for (Set<String> keys : byPartition.values()) {
            stages.add(postingsMap.submitToKeys(keys, remover).toCompletableFuture());
        }
        return awaitReceipts(stages, staleTerms.size(), mutationTimeoutMs);
    }

    static List<MutationReceipt> awaitReceipts(List<CompletableFuture<Map<String, MutationReceipt>>> stages,
                                               int expectedSize,
                                               long timeoutMs) {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        List<MutationReceipt> out = new ArrayList<>(expectedSize);
        for (CompletableFuture<Map<String, MutationReceipt>> stage : stages) {
            long remainingNanos = Math.max(1L, deadlineNanos - System.nanoTime());
            try {
                Map<String, MutationReceipt> batch = stage.get(remainingNanos, TimeUnit.NANOSECONDS);
                if (batch != null) {
                    out.addAll(batch.values());
                }
            } catch (TimeoutException e) {
                cancelAllQuietly(stages);
                throw new StorageException("Hazelcast partition mutation timed out after " + timeoutMs + " ms", e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                cancelAllQuietly(stages);
                throw new StorageException("Interrupted while awaiting Hazelcast partition mutation", e);
            } catch (ExecutionException e) {
                cancelAllQuietly(stages);
                if (e.getCause() instanceof RuntimeException re) {
                    throw re;
                }
                throw new StorageException("Hazelcast partition mutation failed", e.getCause());
            }
        }
        return out;
    }

    private static void cancelAllQuietly(List<CompletableFuture<Map<String, MutationReceipt>>> stages) {
        for (CompletableFuture<Map<String, MutationReceipt>> stage : stages) {
            stage.cancel(true);
        }
    }

    private void scheduleGenerationDestroy(long previousGen) {
        if (generationGraceMs <= 0L) {
            store.destroyGeneration(previousGen);
            return;
        }
        try {
            cleanupExecutor.schedule(() -> {
                if (!store.hazelcast().getLifecycleService().isRunning()) {
                    return;
                }
                if (store.activeGeneration() != previousGen) {
                    store.destroyGeneration(previousGen);
                }
            }, generationGraceMs, TimeUnit.MILLISECONDS);
        } catch (RuntimeException e) {
            log.debug("Deferred cleanup executor rejected generation {} destroy (shutting down?): {}",
                    previousGen, e.toString());
        }
    }

    static void applyFacetsWithRollback(IMap<String, Integer> languagesMap,
                                                IMap<Integer, Integer> yearsMap,
                                                StoredBook previousBook,
                                                BookMetadata newMeta,
                                                Runnable commitBookMetadata) {
        String oldLang = normalizeFacetLanguage(previousBook != null ? previousBook.language() : null);
        String newLang = normalizeFacetLanguage(newMeta != null ? newMeta.language() : null);
        Integer oldYear = normalizeFacetYear(previousBook != null ? previousBook.year() : null);
        Integer newYear = normalizeFacetYear(newMeta != null ? newMeta.year() : null);

        boolean langDecApplied = false;
        boolean langIncApplied = false;
        boolean yearDecApplied = false;
        boolean yearIncApplied = false;

        try {
            if (!Objects.equals(oldLang, newLang)) {
                if (oldLang != null) {
                    languagesMap.executeOnKey(oldLang, new RefCountDeltaEntryProcessor<>(-1));
                    langDecApplied = true;
                }
                if (newLang != null) {
                    languagesMap.executeOnKey(newLang, new RefCountDeltaEntryProcessor<>(1));
                    langIncApplied = true;
                }
            }
            if (!Objects.equals(oldYear, newYear)) {
                if (oldYear != null) {
                    yearsMap.executeOnKey(oldYear, new RefCountDeltaEntryProcessor<>(-1));
                    yearDecApplied = true;
                }
                if (newYear != null) {
                    yearsMap.executeOnKey(newYear, new RefCountDeltaEntryProcessor<>(1));
                    yearIncApplied = true;
                }
            }
            commitBookMetadata.run();
        } catch (RuntimeException e) {
            rollbackQuietly(yearIncApplied ? () -> yearsMap.executeOnKey(newYear, new RefCountDeltaEntryProcessor<>(-1)) : null);
            rollbackQuietly(yearDecApplied ? () -> yearsMap.executeOnKey(oldYear, new RefCountDeltaEntryProcessor<>(1)) : null);
            rollbackQuietly(langIncApplied ? () -> languagesMap.executeOnKey(newLang, new RefCountDeltaEntryProcessor<>(-1)) : null);
            rollbackQuietly(langDecApplied ? () -> languagesMap.executeOnKey(oldLang, new RefCountDeltaEntryProcessor<>(1)) : null);
            throw e;
        }
    }

    private static void rollbackQuietly(Runnable undo) {
        if (undo == null) return;
        try {
            undo.run();
        } catch (RuntimeException ignored) {
            // Best-effort facet rollback
        }
    }

    private static String normalizeFacetLanguage(String lang) {
        return (lang != null && !lang.isEmpty()) ? lang : null;
    }

    private static Integer normalizeFacetYear(Integer year) {
        return (year != null && year > 0) ? year : null;
    }

    private static BookMutationSummary summarize(int bookId, long generation, int upserted, int removed,
                                                 List<MutationReceipt> receipts, long startNano) {
        Set<Integer> partitions = new TreeSet<>();
        Map<String, Integer> byNode = new TreeMap<>();
        Map<String, String> uuidsByNode = new TreeMap<>();
        for (MutationReceipt r : receipts) {
            if (r == null) continue;
            if (r.partitionId() >= 0) {
                partitions.add(r.partitionId());
            }
            byNode.merge(r.ownerNodeId(), 1, Integer::sum);
            uuidsByNode.putIfAbsent(r.ownerNodeId(), r.ownerMemberUuid());
        }
        long elapsedMs = Math.max(0L, (System.nanoTime() - startNano) / 1_000_000L);
        return new BookMutationSummary(
                bookId,
                generation,
                upserted,
                removed,
                Collections.unmodifiableSet(partitions),
                Collections.unmodifiableMap(byNode),
                Collections.unmodifiableMap(uuidsByNode),
                elapsedMs
        );
    }

    private static void unlockQuietly(IMap<Integer, StoredBook> booksMap, int bookId) {
        try {
            booksMap.unlock(bookId);
        } catch (RuntimeException e) {
            log.warn("Could not unlock book {} (lease expired?): {}", bookId, e.toString());
        }
    }
}
