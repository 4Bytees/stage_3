package com.fourbytees.ingestion.role;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.coord.memory.InMemoryCoordination;
import com.fourbytees.common.model.CrawlTask;
import com.fourbytees.common.model.DocumentRecord;
import com.fourbytees.common.model.LedgerEntry;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.common.node.TaskLedger;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.store.KvDocumentStore;
import com.fourbytees.ingestion.outbox.OutboxService;
import com.fourbytees.ingestion.queue.CrawlTaskQueue;
import com.fourbytees.ingestion.source.BookNotFoundException;
import com.fourbytees.ingestion.source.BookSource;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

public class CrawlRoleTest {
    private final InMemoryCoordination coord = new InMemoryCoordination();
    private final DocumentStore documents = new KvDocumentStore(coord.<Integer, DocumentRecord>map("documents"), "t");
    private final CrawlTaskQueue queue = new CrawlTaskQueue(coord.map(SystemConstants.MAP_CRAWL_TASKS), 60_000, 3);
    private final List<String> events = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger downloads = new AtomicInteger();
    private final NodeIdentity identity = new NodeIdentity("node-1", "h", "127.0.0.1", 1, Instant.now());
    private final TaskLedger ledger = new TaskLedger(identity, coord.<String, LedgerEntry>map(SystemConstants.MAP_TASK_LEDGER));
    private volatile BookSource source = id -> {
        downloads.incrementAndGet();
        return new BookSource.Fetched("Title: Book " + id, "body of book " + id);
    };

    private CrawlRole role() {
        OutboxService outbox = new OutboxService(documents, coord.<Integer, String>map(SystemConstants.MAP_BOOK_STATE),
                coord.keyedLock(SystemConstants.LOCKS_PUBLISH), (q, p, persistent) -> events.add(p));
        BookSource delegate = id -> source.fetch(id);
        return new CrawlRole(identity, queue, delegate, documents, outbox, ledger, 2, 10, 50);
    }

    @Test
    void downloadsStoresPublishesAndRecordsEvidence() throws Exception {
        CrawlRole role = role();
        queue.enqueue(7);
        CrawlTask task = queue.claimNext("node-1").orElseThrow();
        role.execute(task);

        assertTrue(documents.exists(7));
        assertEquals("node-1", documents.get(7).orElseThrow().storedBy());
        assertEquals(1, events.size());
        assertEquals(CrawlTask.Status.DONE, queue.get(7).orElseThrow().status());
        LedgerEntry entry = ledger.entries("crawl", null, 0).get(0);
        assertEquals("node-1", entry.nodeId());
        assertEquals(task.taskId(), entry.taskId());
        assertEquals("ok", entry.status());
    }

    @Test
    void doesNotDownloadAgainWhenDocumentExists() throws Exception {
        CrawlRole role = role();
        documents.saveIfAbsent(8, "h", "b", "other-node");
        queue.enqueue(8);
        role.execute(queue.claimNext("node-1").orElseThrow());
        assertEquals(0, downloads.get());
        assertEquals(1, events.size(), "the pending event is still published");
        assertEquals(CrawlTask.Status.DONE, queue.get(8).orElseThrow().status());
    }

    @Test
    void notFoundFailsPermanently() {
        source = id -> { throw new BookNotFoundException(id); };
        CrawlRole role = role();
        queue.enqueue(9);
        role.execute(queue.claimNext("node-1").orElseThrow());
        CrawlTask task = queue.get(9).orElseThrow();
        assertEquals(CrawlTask.Status.FAILED, task.status());
        assertTrue(task.error().contains("HTTP 404"));
        assertFalse(documents.exists(9));
        assertEquals("error", ledger.entries("crawl", null, 0).get(0).status());
    }

    @Test
    void networkErrorIsRetried() {
        source = id -> { throw new IOException("timeout"); };
        CrawlRole role = role();
        queue.enqueue(10);
        role.execute(queue.claimNext("node-1").orElseThrow());
        CrawlTask task = queue.get(10).orElseThrow();
        assertEquals(CrawlTask.Status.PENDING, task.status());
        assertEquals(1, task.attempts());
    }

    @Test
    void brokerOutageDoesNotLoseTheBook() throws Exception {
        OutboxService failing = new OutboxService(documents, coord.<Integer, String>map(SystemConstants.MAP_BOOK_STATE),
                coord.keyedLock(SystemConstants.LOCKS_PUBLISH), (q, p, persistent) -> { throw new IllegalStateException("down"); });
        CrawlRole role = new CrawlRole(identity, queue, id -> source.fetch(id), documents, failing, ledger, 1, 10, 50);
        queue.enqueue(11);
        role.execute(queue.claimNext("node-1").orElseThrow());
        assertTrue(documents.exists(11));
        assertEquals(CrawlTask.Status.DONE, queue.get(11).orElseThrow().status());
        assertEquals(List.of(11), documents.listUnpublishedIds(), "the sweeper will publish it later");
        LedgerEntry entry = ledger.entries("crawl", null, 0).get(0);
        assertTrue(entry.detail() != null && entry.detail().contains("publish_pending"),
                "ledger must record publish_pending when broker send fails");
    }

    @Test
    void backgroundThreadsDrainTheQueue() throws Exception {
        CrawlRole role = role();
        for (int id = 1; id <= 20; id++) queue.enqueue(id);
        role.start();
        assertTrue(role.isRunning());
        long deadline = System.currentTimeMillis() + 10_000;
        while (queue.backlog() > 0 && System.currentTimeMillis() < deadline) Thread.sleep(20);
        role.stop();
        assertFalse(role.isRunning());
        assertEquals(0, queue.backlog());
        assertEquals(20, documents.listIds().size());
        assertEquals(20, downloads.get(), "each book downloaded exactly once");
        assertEquals(20, ledger.executedHere("crawl"));
    }

    @Test
    void startAndStopAreIdempotent() {
        CrawlRole role = role();
        role.start();
        role.start();
        role.stop();
        role.stop();
        assertFalse(role.isRunning());
        role.start();
        assertTrue(role.isRunning());
        role.stop();
    }

    @Test
    void clampsNonPositiveIntervalsWithoutKillingCrawlerThreads() throws Exception {
        // Arrange
        OutboxService outbox = new OutboxService(documents, coord.<Integer, String>map(SystemConstants.MAP_BOOK_STATE),
                coord.keyedLock(SystemConstants.LOCKS_PUBLISH), (q, p, persistent) -> events.add(p));
        CrawlRole clampedRole = new CrawlRole(identity, queue, id -> source.fetch(id), documents, outbox, ledger, 1, -5L, -10L);
        queue.enqueue(55);

        // Act
        clampedRole.start();
        try {
            long deadline = System.currentTimeMillis() + 3_000L;
            while (queue.backlog() > 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(15L);
            }
        } finally {
            clampedRole.stop();
        }

        // Assert
        assertTrue(documents.exists(55));
        assertEquals(0, queue.backlog());
    }
}
