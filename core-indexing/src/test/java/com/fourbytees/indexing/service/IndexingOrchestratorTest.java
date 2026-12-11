package com.fourbytees.indexing.service;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.model.BookClaim;
import com.fourbytees.common.model.DocumentRecord;
import com.fourbytees.common.model.LedgerEntry;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.spi.KeyValueStore;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class IndexingOrchestratorTest {
    private final IndexingFixture f = new IndexingFixture();

    @Test
    void indexesADownloadedBookAndPublishesTheEvent() throws Exception {
        f.downloaded(1, "whale sea whale ocean whale");
        assertEquals(IndexingResult.INDEXED, f.orchestrator.indexDownloadedBook(1));

        assertEquals(List.of(0, 2, 4), f.writer.positions(1, "whale"));
        assertEquals("Book 1", f.writer.books().get(1).title());
        assertEquals(SystemConstants.STATE_INDEXED, f.bookState.get(1));
        assertEquals(1, f.coord.indexVersion().current());
        assertEquals(1, f.published.size());
        assertTrue(f.published.get(0).contains("\"index_version\":1"));
        assertTrue(f.outbox.keys().isEmpty(), "event left the outbox after publication");

        List<LedgerEntry> entries = f.ledger.entries("index", null, 0);
        assertEquals(1, entries.size());
        assertEquals("node-1", entries.get(0).nodeId());
    }

    @Test
    void duplicateDeliveryIsAcknowledgedWithoutReindexing() throws Exception {
        f.downloaded(1, "whale sea");
        f.orchestrator.indexDownloadedBook(1);
        assertEquals(IndexingResult.ALREADY_INDEXED, f.orchestrator.indexDownloadedBook(1));
        assertEquals(1, f.writer.writes.get());
        assertEquals(1, f.ledger.entries("index", null, 0).size(), "duplicates are not recorded as work");
        assertEquals(1, f.coord.indexVersion().current());
    }

    @Test
    void recentClaimOfAnotherNodeMeansRetryLater() throws Exception {
        f.downloaded(2, "ocean wave");
        f.bookState.put(2, SystemConstants.STATE_INDEXING);
        KeyValueStore<Integer, BookClaim> claims = f.coord.map(SystemConstants.MAP_BOOK_CLAIMS);
        claims.put(2, new BookClaim("someone-else", System.currentTimeMillis()));

        assertEquals(IndexingResult.RETRY_LATER, f.orchestrator.indexDownloadedBook(2));
        assertEquals(0, f.writer.writes.get());
    }

    @Test
    void expiredClaimIsTakenOver() throws Exception {
        f.downloaded(3, "ocean wave");
        f.bookState.put(3, SystemConstants.STATE_INDEXING);
        KeyValueStore<Integer, BookClaim> claims = f.coord.map(SystemConstants.MAP_BOOK_CLAIMS);
        claims.put(3, new BookClaim("dead-node", System.currentTimeMillis() - f.config.indexingTimeoutMs - 1000));

        assertEquals(IndexingResult.INDEXED, f.orchestrator.indexDownloadedBook(3));
        assertNull(claims.get(3), "own claim removed after success");
    }

    @Test
    void failedWriteReleasesTheClaimSoARetrySucceeds() throws Exception {
        f.downloaded(4, "ocean wave");
        f.writer.failNextWrite();
        assertThrows(IllegalStateException.class, () -> f.orchestrator.indexDownloadedBook(4));
        KeyValueStore<Integer, BookClaim> claims = f.coord.map(SystemConstants.MAP_BOOK_CLAIMS);
        assertNull(claims.get(4));
        assertEquals("error", f.ledger.entries("index", null, 0).get(0).status());

        assertEquals(IndexingResult.INDEXED, f.orchestrator.indexDownloadedBook(4));
        assertEquals(SystemConstants.STATE_INDEXED, f.bookState.get(4));
    }

    @Test
    void missingDocumentFailsWithNoSuchFile() throws Exception {
        f.bookState.put(5, SystemConstants.STATE_DOWNLOADED);
        assertThrows(NoSuchFileException.class, () -> f.orchestrator.indexDownloadedBook(5));
    }

    @Test
    void missingStateIsToleratedWhenTheDocumentExists() throws Exception {
        f.downloaded(6, "ocean wave");
        f.bookState.remove(6);
        assertEquals(IndexingResult.INDEXED, f.orchestrator.indexDownloadedBook(6));
    }

    @Test
    void unknownBookWithoutDocumentIsRetriedLater() throws Exception {
        assertEquals(IndexingResult.RETRY_LATER, f.orchestrator.indexDownloadedBook(77));
    }

    @Test
    void brokerOutageLeavesTheEventInTheOutboxUntilFlushed() throws Exception {
        f.downloaded(8, "ocean wave");
        f.brokerUp.set(false);
        assertEquals(IndexingResult.INDEXED, f.orchestrator.indexDownloadedBook(8));
        assertEquals(SystemConstants.STATE_INDEXED, f.bookState.get(8), "indexing does not depend on the broker");
        assertEquals(1, f.publisher.pendingEventIds().size());
        assertEquals(0, f.published.size());
        assertEquals(1, f.writer.writes.get(), "the index write is never repeated");

        f.brokerUp.set(true);
        assertEquals(1, f.orchestrator.flushPendingEvents());
        assertEquals(1, f.published.size());
        assertTrue(f.publisher.pendingEventIds().isEmpty());
        assertEquals(1, f.writer.writes.get());
    }

    @Test
    void forcedIndexBypassesTheClaimAndRepeatsTheWrite() throws Exception {
        f.downloaded(9, "ocean wave");
        f.orchestrator.indexDownloadedBook(9);
        assertTrue(f.orchestrator.indexBook(9, true));
        assertEquals(2, f.writer.writes.get());
        assertEquals(2, f.coord.indexVersion().current());
    }

    @Test
    void versionsIncreaseWithEveryIndexedBook() throws Exception {
        for (int id = 10; id < 15; id++) {
            f.downloaded(id, "ocean wave " + id);
            f.orchestrator.indexDownloadedBook(id);
        }
        assertEquals(5, f.coord.indexVersion().current());
        assertEquals(5, f.published.size());
    }

    @Test
    void twoNodesRacingForTheSameBookIndexItOnce() throws Exception {
        f.downloaded(20, "ocean wave");
        IndexingOrchestrator second = new IndexingOrchestrator(f.config, f.coord, f.documents, f.writer,
                f.publisher, f.ledger, "node-2");
        IndexingResult[] results = new IndexingResult[2];
        Thread a = new Thread(() -> results[0] = run(f.orchestrator));
        Thread b = new Thread(() -> results[1] = run(second));
        a.start(); b.start(); a.join(); b.join();
        int indexed = 0;
        for (IndexingResult r : results) if (r == IndexingResult.INDEXED) indexed++;
        assertEquals(1, indexed, "exactly one node does the work");
        assertEquals(1, f.writer.writes.get());
    }

    @Test
    void forcedIndexOnMissingOrFailingBookDoesNotLeaveStuckIndexingState() throws Exception {
        // Arrange
        f.downloaded(30, "ocean wave");
        f.orchestrator.indexDownloadedBook(30);
        assertEquals(SystemConstants.STATE_INDEXED, f.bookState.get(30));

        // Act & Assert 1: missing book does not create phantom INDEXING state
        assertThrows(NoSuchFileException.class, () -> f.orchestrator.indexBook(999, true));
        assertNull(f.bookState.get(999), "missing document must not leave STATE_INDEXING behind");

        // Act & Assert 2: write failure during forced re-index restores previous STATE_INDEXED
        f.writer.failNextWrite();
        assertThrows(IllegalStateException.class, () -> f.orchestrator.indexBook(30, true));
        assertEquals(SystemConstants.STATE_INDEXED, f.bookState.get(30),
                "failed forced re-index must restore prior STATE_INDEXED");
    }

    @Test
    void supersededClaimDuringParseDoesNotDoubleWriteOrDoubleIncrementVersion() throws Exception {
        // Arrange
        f.downloaded(40, "ocean wave");
        CountDownLatch slowNodeEnteredParse = new CountDownLatch(1);
        CountDownLatch allowSlowNodeToContinue = new CountDownLatch(1);
        DocumentStore pausingDocs = new DocumentStore() {
            @Override public boolean saveIfAbsent(int bookId, String header, String body, String downloadedBy) throws IOException {
                return f.documents.saveIfAbsent(bookId, header, body, downloadedBy);
            }
            @Override public Optional<DocumentRecord> get(int bookId) {
                slowNodeEnteredParse.countDown();
                try {
                    allowSlowNodeToContinue.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return f.documents.get(bookId);
            }
            @Override public boolean exists(int bookId) { return f.documents.exists(bookId); }
            @Override public List<Integer> listIds() { return f.documents.listIds(); }
            @Override public boolean isPublished(int bookId) { return f.documents.isPublished(bookId); }
            @Override public void markPublished(int bookId) { f.documents.markPublished(bookId); }
            @Override public List<Integer> listUnpublishedIds() { return f.documents.listUnpublishedIds(); }
            @Override public String describe() { return "pausing-docs"; }
        };

        IndexingOrchestrator slowNode = new IndexingOrchestrator(f.config, f.coord, pausingDocs, f.writer,
                f.publisher, f.ledger, "slow-node");
        IndexingOrchestrator peerNode = new IndexingOrchestrator(f.config, f.coord, f.documents, f.writer,
                f.publisher, f.ledger, "peer-node");

        IndexingResult[] slowOutcome = new IndexingResult[1];
        Thread slowThread = new Thread(() -> {
            try {
                slowOutcome[0] = slowNode.indexDownloadedBook(40);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        // Act
        slowThread.start();
        assertTrue(slowNodeEnteredParse.await(2, TimeUnit.SECONDS));
        // Simulate slow-node claim expiry while stuck in parseBook, allowing peer-node to take over and finish
        KeyValueStore<Integer, BookClaim> claims = f.coord.map(SystemConstants.MAP_BOOK_CLAIMS);
        claims.put(40, new BookClaim("slow-node", System.currentTimeMillis() - f.config.indexingTimeoutMs - 1_000L));
        assertEquals(IndexingResult.INDEXED, peerNode.indexDownloadedBook(40));

        allowSlowNodeToContinue.countDown();
        slowThread.join(3_000L);

        // Assert
        assertEquals(IndexingResult.ALREADY_INDEXED, slowOutcome[0]);
        assertEquals(1, f.writer.writes.get(), "superseded claimant must not write a second time");
        assertEquals(1L, f.coord.indexVersion().current(), "indexVersion must only increment once");
    }

    private static IndexingResult run(IndexingOrchestrator o) {
        try {
            return o.indexDownloadedBook(20);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
