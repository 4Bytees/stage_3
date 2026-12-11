package com.fourbytees.indexing.service;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.node.TaskLedger;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.DistributedLock;
import com.fourbytees.common.spi.IndexVersion;
import com.fourbytees.common.spi.IndexWriter;
import com.fourbytees.common.spi.KeyValueStore;
import com.fourbytees.common.spi.RebuildSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class IndexRebuilder {
    private static final Logger log = LoggerFactory.getLogger(IndexRebuilder.class);
    static final long DEFAULT_PARSE_TASK_TIMEOUT_MS = 30_000L;

    public interface BookSource {
        List<Integer> listReadyBookIds() throws IOException;

        ParsedBook parseBook(int bookId) throws Exception;
    }

    @FunctionalInterface
    public interface SnapshotPublisher {
        void onVersionPublished(long version, String dbPath, long publishedAtEpochMs);
    }

    public record RebuildResult(int booksProcessed, double elapsedSeconds) {}

    public static class RebuildInProgressException extends RuntimeException {
        public RebuildInProgressException() {
            super("An index rebuild is already in progress");
        }
    }

    public static class RebuildFailedException extends Exception {
        public RebuildFailedException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private final IndexWriter writer;
    private final BookSource source;
    private final int workerThreads;
    private final ExecutorService executor;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final DistributedLock rebuildLock;
    private final DistributedLock writerLock;
    private final IndexVersion indexVersion;
    private final KeyValueStore<Integer, String> bookState;
    private final TaskLedger ledger;
    private final String indexDbPath;
    private final SnapshotPublisher snapshotPublisher;
    private final long parseTaskTimeoutMs;

    public IndexRebuilder(IndexWriter writer, Coordination coordination, BookSource source, int workerThreads,
                          long writerLeaseMs, long rebuildLeaseMs, TaskLedger ledger) {
        this(writer, coordination, source, workerThreads, writerLeaseMs, rebuildLeaseMs, ledger, null, null,
                DEFAULT_PARSE_TASK_TIMEOUT_MS);
    }

    public IndexRebuilder(IndexWriter writer, Coordination coordination, BookSource source, int workerThreads,
                          long writerLeaseMs, long rebuildLeaseMs, TaskLedger ledger,
                          String indexDbPath, SnapshotPublisher snapshotPublisher) {
        this(writer, coordination, source, workerThreads, writerLeaseMs, rebuildLeaseMs, ledger,
                indexDbPath, snapshotPublisher, DEFAULT_PARSE_TASK_TIMEOUT_MS);
    }

    IndexRebuilder(IndexWriter writer, Coordination coordination, BookSource source, int workerThreads,
                   long writerLeaseMs, long rebuildLeaseMs, TaskLedger ledger,
                   String indexDbPath, SnapshotPublisher snapshotPublisher, long parseTaskTimeoutMs) {
        if (parseTaskTimeoutMs <= 0L) {
            throw new IllegalArgumentException("parseTaskTimeoutMs must be positive, got " + parseTaskTimeoutMs);
        }
        this.indexDbPath = indexDbPath;
        this.snapshotPublisher = snapshotPublisher;
        this.parseTaskTimeoutMs = parseTaskTimeoutMs;
        this.writer = writer;
        this.source = source;
        this.workerThreads = Math.max(1, workerThreads);
        this.rebuildLock = coordination.exclusiveLock(SystemConstants.LOCK_INDEX_REBUILD, rebuildLeaseMs);
        this.writerLock = coordination.exclusiveLock(SystemConstants.LOCK_INDEX_WRITER, writerLeaseMs);
        this.indexVersion = coordination.indexVersion();
        this.bookState = coordination.map(SystemConstants.MAP_BOOK_STATE);
        this.ledger = ledger;
        AtomicInteger counter = new AtomicInteger();
        this.executor = Executors.newFixedThreadPool(this.workerThreads, r -> {
            Thread t = new Thread(r, "index-rebuild-" + counter.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
    }

    public RebuildResult rebuild() throws RebuildFailedException {
        if (!running.compareAndSet(false, true)) {
            throw new RebuildInProgressException();
        }
        boolean rebuildLockHeld = false;
        boolean committed = false;
        RebuildSession session = null;
        try (TaskLedger.Scope scope = ledger.begin(SystemConstants.TASK_INDEX, 0)) {
            scope.detail("full rebuild");
            try {
                rebuildLockHeld = rebuildLock.tryLock();
                if (!rebuildLockHeld) {
                    scope.discard();
                    throw new RebuildInProgressException();
                }
                long start = System.nanoTime();
                session = writer.beginRebuild();
                Set<Integer> indexed = new HashSet<>();
                indexInto(session, source.listReadyBookIds(), indexed);

                long newVersion;
                writerLock.lock();
                try {
                    List<Integer> late = new ArrayList<>();
                    for (int bookId : source.listReadyBookIds()) {
                        if (!indexed.contains(bookId)) late.add(bookId);
                    }
                    indexInto(session, late, indexed);
                    session.commit();
                    committed = true;
                    session = null;
                    // Design A: the snapshot file must exist BEFORE the version becomes visible.
                    // writerLock is held, so nobody else can bump the counter in between.
                    if (snapshotPublisher != null && indexDbPath != null) {
                        long next = indexVersion.current() + 1;
                        snapshotPublisher.onVersionPublished(next, indexDbPath, System.currentTimeMillis());
                    }
                    newVersion = indexVersion.increment();
                } finally {
                    IndexingOrchestrator.unlockQuietly(writerLock);
                }
                for (int bookId : indexed) {
                    bookState.put(bookId, SystemConstants.STATE_INDEXED);
                }
                double seconds = (System.nanoTime() - start) / 1_000_000_000.0;
                scope.detail("books=" + indexed.size() + " version=" + newVersion);
                log.info("Index rebuilt with {} books. Published version: {}.", indexed.size(), newVersion);
                return new RebuildResult(indexed.size(), seconds);
            } catch (RebuildInProgressException e) {
                throw e;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                scope.fail("interrupted");
                log.warn("Index rebuild interrupted.");
                throw new RebuildFailedException("Index rebuild interrupted", e);
            } catch (Exception e) {
                scope.fail(e.toString());
                if (!committed) {
                    log.error("Index rebuild failed. The previous index remains active.", e);
                } else {
                    log.error("Index rebuild failed during post-commit publication or state update.", e);
                }
                throw new RebuildFailedException("Index rebuild failed", e);
            }
        } finally {
            if (session != null) {
                try {
                    session.abort();
                } catch (RuntimeException e) {
                    log.warn("Failed to abort uncommitted rebuild session cleanly: {}", e.toString());
                }
            }
            if (rebuildLockHeld) {
                IndexingOrchestrator.unlockQuietly(rebuildLock);
            }
            running.set(false);
        }
    }

    private void indexInto(RebuildSession target, List<Integer> bookIds, Set<Integer> indexed) throws Exception {
        int batchSize = workerThreads * 2;
        for (int from = 0; from < bookIds.size(); from += batchSize) {
            List<Integer> batch = bookIds.subList(from, Math.min(from + batchSize, bookIds.size()));
            List<Future<ParsedBook>> futures = new ArrayList<>();
            for (int bookId : batch) {
                futures.add(executor.submit(() -> source.parseBook(bookId)));
            }
            try {
                for (int i = 0; i < batch.size(); i++) {
                    ParsedBook parsed = futures.get(i).get(parseTaskTimeoutMs, TimeUnit.MILLISECONDS);
                    target.saveBookIndex(parsed.metadata(), parsed.postings());
                    indexed.add(batch.get(i));
                }
            } catch (InterruptedException e) {
                futures.forEach(f -> f.cancel(true));
                Thread.currentThread().interrupt();
                throw e;
            } catch (TimeoutException e) {
                futures.forEach(f -> f.cancel(true));
                throw new TimeoutException("Timed out parsing book batch during rebuild after "
                        + parseTaskTimeoutMs + " ms");
            } catch (ExecutionException e) {
                futures.forEach(f -> f.cancel(true));
                if (e.getCause() instanceof Exception cause) throw cause;
                throw e;
            } catch (Exception e) {
                futures.forEach(f -> f.cancel(true));
                throw e;
            }
        }
    }

    public void shutdown() {
        executor.shutdownNow();
        try {
            executor.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
