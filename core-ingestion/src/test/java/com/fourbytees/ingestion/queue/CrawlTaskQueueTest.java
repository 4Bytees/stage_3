package com.fourbytees.ingestion.queue;

import com.fourbytees.common.coord.memory.InMemoryStore;
import com.fourbytees.common.model.CrawlTask;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

public class CrawlTaskQueueTest {

    private CrawlTaskQueue queue(long leaseMs, int maxAttempts) {
        return new CrawlTaskQueue(new InMemoryStore<Integer, CrawlTask>(), leaseMs, maxAttempts);
    }

    @Test
    void enqueueIsIdempotent() {
        CrawlTaskQueue q = queue(1000, 3);
        var first = q.enqueue(10);
        var second = q.enqueue(10);
        assertEquals(CrawlTaskQueue.EnqueueOutcome.ENQUEUED, first.outcome());
        assertEquals(CrawlTaskQueue.EnqueueOutcome.ALREADY_QUEUED, second.outcome());
        assertEquals(first.task().taskId(), second.task().taskId());
        assertEquals(1, q.stats().get(CrawlTask.Status.PENDING));
    }

    @Test
    void concurrentEnqueueCreatesOneTask() throws Exception {
        CrawlTaskQueue q = queue(1000, 3);
        int threads = 16;
        AtomicInteger enqueued = new AtomicInteger();
        CountDownLatch go = new CountDownLatch(1);
        Thread[] pool = new Thread[threads];
        for (int i = 0; i < threads; i++) {
            pool[i] = new Thread(() -> {
                try { go.await(); } catch (InterruptedException e) { return; }
                if (q.enqueue(99).outcome() == CrawlTaskQueue.EnqueueOutcome.ENQUEUED) enqueued.incrementAndGet();
            });
            pool[i].start();
        }
        go.countDown();
        for (Thread t : pool) t.join();
        assertEquals(1, enqueued.get());
        assertEquals(1, q.backlog());
    }

    @Test
    void everyTaskIsClaimedByExactlyOneNode() throws Exception {
        CrawlTaskQueue q = queue(60_000, 3);
        for (int id = 1; id <= 60; id++) q.enqueue(id);
        Map<Integer, String> owners = new ConcurrentHashMap<>();
        AtomicInteger duplicates = new AtomicInteger();
        Thread[] pool = new Thread[8];
        for (int i = 0; i < pool.length; i++) {
            final String node = "node-" + i;
            pool[i] = new Thread(() -> {
                Optional<CrawlTask> task;
                while ((task = q.claimNext(node)).isPresent()) {
                    if (owners.putIfAbsent(task.get().bookId(), node) != null) duplicates.incrementAndGet();
                }
            });
            pool[i].start();
        }
        for (Thread t : pool) t.join();
        assertEquals(0, duplicates.get(), "a task was handed to two nodes");
        assertEquals(60, owners.size());
        Set<String> nodes = Set.copyOf(owners.values());
        assertTrue(nodes.size() >= 1);
    }

    @Test
    void expiredLeaseIsReclaimedByAnotherNode() {
        CrawlTaskQueue q = queue(1000, 3);
        q.enqueue(5, 0L);
        CrawlTask first = q.claimNext("n1", 0L).orElseThrow();
        assertEquals(1, first.attempts());
        assertTrue(q.claimNext("n2", 500L).isEmpty(), "lease still valid");
        CrawlTask second = q.claimNext("n2", 1000L).orElseThrow();
        assertEquals("n2", second.claimedBy());
        assertEquals(2, second.attempts());
    }

    @Test
    void givesUpAfterMaxAttempts() {
        CrawlTaskQueue q = queue(1000, 2);
        q.enqueue(5, 0L);
        q.claimNext("n1", 0L);
        q.claimNext("n2", 1000L);
        assertTrue(q.claimNext("n3", 2000L).isEmpty());
        CrawlTask task = q.get(5).orElseThrow();
        assertEquals(CrawlTask.Status.FAILED, task.status());
    }

    @Test
    void staleOwnerCannotCompleteAfterTakeover() {
        CrawlTaskQueue q = queue(1000, 3);
        q.enqueue(5, 0L);
        CrawlTask old = q.claimNext("n1", 0L).orElseThrow();
        CrawlTask fresh = q.claimNext("n2", 1000L).orElseThrow();
        assertFalse(q.complete(old), "n1 lost its lease");
        assertTrue(q.complete(fresh));
        assertEquals(CrawlTask.Status.DONE, q.get(5).orElseThrow().status());
    }

    @Test
    void retryableFailureReturnsToPendingThenFails() {
        CrawlTaskQueue q = queue(60_000, 2);
        q.enqueue(8, 0L);
        CrawlTask a = q.claimNext("n1", 1L).orElseThrow();
        assertTrue(q.fail(a, "timeout", true));
        assertEquals(CrawlTask.Status.PENDING, q.get(8).orElseThrow().status());
        CrawlTask b = q.claimNext("n1", 2L).orElseThrow();
        assertEquals(2, b.attempts());
        assertTrue(q.fail(b, "timeout again", true));
        assertEquals(CrawlTask.Status.FAILED, q.get(8).orElseThrow().status(), "attempts exhausted");
    }

    @Test
    void permanentFailureAndRequeue() {
        CrawlTaskQueue q = queue(60_000, 3);
        q.enqueue(9, 0L);
        CrawlTask a = q.claimNext("n1", 1L).orElseThrow();
        q.fail(a, "HTTP 404", false);
        assertEquals(CrawlTask.Status.FAILED, q.get(9).orElseThrow().status());
        assertEquals(CrawlTaskQueue.EnqueueOutcome.REQUEUED_AFTER_FAILURE, q.enqueue(9, 5L).outcome());
        assertEquals(CrawlTask.Status.PENDING, q.get(9).orElseThrow().status());
        assertEquals(0, q.get(9).orElseThrow().attempts(), "a manual retry starts fresh");
    }

    @Test
    void oldestTaskIsClaimedFirst() {
        CrawlTaskQueue q = queue(60_000, 3);
        q.enqueue(30, 300L);
        q.enqueue(10, 100L);
        q.enqueue(20, 200L);
        assertEquals(10, q.claimNext("n", 1000L).orElseThrow().bookId());
        assertEquals(20, q.claimNext("n", 1000L).orElseThrow().bookId());
        assertEquals(30, q.claimNext("n", 1000L).orElseThrow().bookId());
        assertTrue(q.claimNext("n", 1000L).isEmpty());
    }

    @Test
    void rejectsInvalidConstructorParametersFailFast() {
        // Arrange
        InMemoryStore<Integer, CrawlTask> store = new InMemoryStore<>();

        // Act & Assert
        assertThrows(NullPointerException.class, () -> new CrawlTaskQueue(null, 1_000L, 3));
        assertThrows(IllegalArgumentException.class, () -> new CrawlTaskQueue(store, 0L, 3));
        assertThrows(IllegalArgumentException.class, () -> new CrawlTaskQueue(store, -500L, 3));
        assertThrows(IllegalArgumentException.class, () -> new CrawlTaskQueue(store, 1_000L, 0));
    }
}
