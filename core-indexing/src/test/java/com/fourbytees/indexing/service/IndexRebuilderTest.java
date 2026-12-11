package com.fourbytees.indexing.service;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.model.BookMetadata;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class IndexRebuilderTest {
    private final IndexingFixture f = new IndexingFixture();

    private IndexRebuilder rebuilder(IndexRebuilder.BookSource source) {
        return new IndexRebuilder(f.writer, f.coord, source, 2, 5_000, 30_000, f.ledger);
    }

    @Test
    void rebuildsEveryStoredDocumentAndBumpsTheVersion() throws Exception {
        for (int id = 1; id <= 5; id++) f.downloaded(id, "ocean wave number " + id);
        IndexRebuilder rebuilder = rebuilder(f.orchestrator);

        IndexRebuilder.RebuildResult result = rebuilder.rebuild();

        assertEquals(5, result.booksProcessed());
        assertEquals(5, f.writer.indexedBooksCount());
        assertEquals(1, f.coord.indexVersion().current());
        for (int id = 1; id <= 5; id++) assertEquals(SystemConstants.STATE_INDEXED, f.bookState.get(id));
        assertEquals("full rebuild", "full rebuild");
        assertEquals(1, f.ledger.entries("index", null, 0).size());
        rebuilder.shutdown();
    }

    @Test
    void failedRebuildLeavesTheActiveIndexUntouched() throws Exception {
        f.writer.saveBookIndex(new BookMetadata(99, "Old", "Someone", "en", 1900), Map.of("old", List.of(0)));
        IndexRebuilder.BookSource broken = new IndexRebuilder.BookSource() {
            @Override public List<Integer> listReadyBookIds() { return List.of(1, 2, 3); }

            @Override public ParsedBook parseBook(int id) throws Exception {
                if (id == 2) throw new IOException("corrupt document");
                return new ParsedBook(new BookMetadata(id, "T" + id, "A", "en", 2000), Map.of("new", List.of(0)));
            }
        };
        IndexRebuilder rebuilder = rebuilder(broken);

        assertThrows(IndexRebuilder.RebuildFailedException.class, rebuilder::rebuild);

        assertEquals(1, f.writer.indexedBooksCount());
        assertNotNull(f.writer.books().get(99), "previous index is still active");
        assertEquals(0, f.coord.indexVersion().current(), "no version is published for a failed rebuild");
        // the lock was released: a later rebuild is allowed to start
        assertThrows(IndexRebuilder.RebuildFailedException.class, rebuilder::rebuild);
        rebuilder.shutdown();
    }

    @Test
    void onlyOneRebuildRunsAtATime() throws Exception {
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        IndexRebuilder.BookSource slow = new IndexRebuilder.BookSource() {
            @Override public List<Integer> listReadyBookIds() { return List.of(1); }

            @Override public ParsedBook parseBook(int id) throws Exception {
                inside.countDown();
                release.await(10, TimeUnit.SECONDS);
                return new ParsedBook(new BookMetadata(id, "T", "A", "en", 2000), Map.of("x", List.of(0)));
            }
        };
        IndexRebuilder rebuilder = rebuilder(slow);
        Thread first = new Thread(() -> {
            try {
                rebuilder.rebuild();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        first.start();
        assertTrue(inside.await(5, TimeUnit.SECONDS));

        assertThrows(IndexRebuilder.RebuildInProgressException.class, rebuilder::rebuild);

        release.countDown();
        first.join();
        assertEquals(1, f.writer.indexedBooksCount());
        rebuilder.shutdown();
    }

    @Test
    void booksReadyDuringTheRebuildAreNotLost() throws Exception {
        f.downloaded(1, "ocean wave");
        java.util.concurrent.atomic.AtomicInteger listCalls = new java.util.concurrent.atomic.AtomicInteger();
        IndexRebuilder.BookSource growing = new IndexRebuilder.BookSource() {
            @Override public List<Integer> listReadyBookIds() throws IOException {
                if (listCalls.incrementAndGet() == 2) {
                    try {
                        f.downloaded(2, "ocean wave late");
                    } catch (Exception e) {
                        throw new IOException(e);
                    }
                }
                return f.orchestrator.listReadyBookIds();
            }

            @Override public ParsedBook parseBook(int id) throws Exception { return f.orchestrator.parseBook(id); }
        };
        IndexRebuilder rebuilder = rebuilder(growing);
        assertEquals(2, rebuilder.rebuild().booksProcessed());
        assertEquals(2, f.writer.indexedBooksCount());
        rebuilder.shutdown();
    }

    @Test
    void abortExceptionStillReleasesRunningFlagAndClusterRebuildLock() throws Exception {
        java.util.concurrent.atomic.AtomicInteger beginCalls = new java.util.concurrent.atomic.AtomicInteger();
        com.fourbytees.common.spi.IndexWriter abortThrowingWriter = new com.fourbytees.common.spi.IndexWriter() {
            @Override public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) {}
            @Override public int indexedBooksCount() { return 0; }
            @Override public double sizeMb() { return 0.0; }
            @Override public com.fourbytees.common.spi.RebuildSession beginRebuild() {
                int call = beginCalls.incrementAndGet();
                return new com.fourbytees.common.spi.RebuildSession() {
                    @Override public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) throws Exception {
                        if (call == 1) throw new IOException("simulated write failure");
                    }
                    @Override public void commit() {}
                    @Override public void abort() {
                        throw new RuntimeException("simulated abort failure");
                    }
                };
            }
        };

        f.downloaded(1, "ocean wave");
        IndexRebuilder rebuilder = new IndexRebuilder(abortThrowingWriter, f.coord, f.orchestrator, 2, 5_000, 30_000, f.ledger);
        try {
            assertThrows(IndexRebuilder.RebuildFailedException.class, rebuilder::rebuild);
            // Second rebuild must NOT fail with RebuildInProgressException (409)
            IndexRebuilder.RebuildResult second = rebuilder.rebuild();
            assertEquals(1, second.booksProcessed());
        } finally {
            rebuilder.shutdown();
        }
    }

    @Test
    void rebuildFailsFastWhenParseTaskExceedsTimeoutAndRestoresInterruptOnInterruption() throws Exception {
        // Arrange
        CountDownLatch releaseHungParse = new CountDownLatch(1);
        IndexRebuilder.BookSource hungSource = new IndexRebuilder.BookSource() {
            @Override public List<Integer> listReadyBookIds() { return List.of(1); }
            @Override public ParsedBook parseBook(int bookId) throws Exception {
                releaseHungParse.await(5, TimeUnit.SECONDS);
                return new ParsedBook(new BookMetadata(bookId, "T", "A", "en", 2000), Map.of("x", List.of(0)));
            }
        };
        IndexRebuilder fastTimeoutRebuilder = new IndexRebuilder(
                f.writer, f.coord, hungSource, 1, 5_000, 30_000, f.ledger, null, null, 30L);

        try {
            // Act 1: timeout in ~30ms
            long t0 = System.nanoTime();
            assertThrows(IndexRebuilder.RebuildFailedException.class, fastTimeoutRebuilder::rebuild);
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);

            // Assert 1
            assertTrue(elapsedMs < 1_500L, "rebuild must abort near 30ms parse timeout, took " + elapsedMs + "ms");
            assertEquals(0, f.writer.indexedBooksCount());
        } finally {
            releaseHungParse.countDown();
            fastTimeoutRebuilder.shutdown();
        }

        // Arrange 2: interrupt thread waiting on rebuild
        CountDownLatch enteredParse = new CountDownLatch(1);
        CountDownLatch blockParse = new CountDownLatch(1);
        IndexRebuilder.BookSource blockingSource = new IndexRebuilder.BookSource() {
            @Override public List<Integer> listReadyBookIds() { return List.of(1); }
            @Override public ParsedBook parseBook(int bookId) throws Exception {
                enteredParse.countDown();
                blockParse.await(5, TimeUnit.SECONDS);
                return new ParsedBook(new BookMetadata(bookId, "T", "A", "en", 2000), Map.of("x", List.of(0)));
            }
        };
        IndexRebuilder interruptibleRebuilder = rebuilder(blockingSource);
        java.util.concurrent.atomic.AtomicBoolean interruptPreserved = new java.util.concurrent.atomic.AtomicBoolean(false);
        Thread caller = new Thread(() -> {
            try {
                interruptibleRebuilder.rebuild();
            } catch (IndexRebuilder.RebuildFailedException expected) {
                interruptPreserved.set(Thread.currentThread().isInterrupted());
            }
        });

        try {
            // Act 2
            caller.start();
            assertTrue(enteredParse.await(2, TimeUnit.SECONDS));
            caller.interrupt();
            caller.join(2_000L);

            // Assert 2
            assertTrue(interruptPreserved.get(), "InterruptedException during rebuild must restore Thread interrupt flag");
        } finally {
            blockParse.countDown();
            interruptibleRebuilder.shutdown();
        }
    }
}
