package com.fourbytees.ingestion.queue;

import com.fourbytees.common.model.CrawlTask;
import com.fourbytees.common.node.TaskIds;
import com.fourbytees.common.spi.KeyValueStore;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public class CrawlTaskQueue {

    public enum EnqueueOutcome { ENQUEUED, ALREADY_QUEUED, REQUEUED_AFTER_FAILURE }

    public record EnqueueResult(EnqueueOutcome outcome, CrawlTask task) {}

    private final KeyValueStore<Integer, CrawlTask> store;
    private final long leaseMs;
    private final int maxAttempts;

    public CrawlTaskQueue(KeyValueStore<Integer, CrawlTask> store, long leaseMs, int maxAttempts) {
        this.store = Objects.requireNonNull(store, "CrawlTaskQueue store must not be null");
        if (leaseMs <= 0L) {
            throw new IllegalArgumentException("CrawlTaskQueue leaseMs must be positive, got " + leaseMs);
        }
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("CrawlTaskQueue maxAttempts must be at least 1, got " + maxAttempts);
        }
        this.leaseMs = leaseMs;
        this.maxAttempts = maxAttempts;
    }

    public long leaseMs() {
        return leaseMs;
    }

    public EnqueueResult enqueue(int bookId) {
        return enqueue(bookId, System.currentTimeMillis());
    }

    EnqueueResult enqueue(int bookId, long nowMs) {
        CrawlTask fresh = CrawlTask.pending(TaskIds.newTaskId("crawl", bookId), bookId, nowMs);
        CrawlTask existing = store.putIfAbsent(bookId, fresh);
        if (existing == null) {
            return new EnqueueResult(EnqueueOutcome.ENQUEUED, fresh);
        }
        if (existing.status() == CrawlTask.Status.FAILED && store.replace(bookId, existing, fresh)) {
            return new EnqueueResult(EnqueueOutcome.REQUEUED_AFTER_FAILURE, fresh);
        }
        CrawlTask current = store.get(bookId);
        return new EnqueueResult(EnqueueOutcome.ALREADY_QUEUED, current != null ? current : existing);
    }

    public Optional<CrawlTask> get(int bookId) {
        return Optional.ofNullable(store.get(bookId));
    }

    public Optional<CrawlTask> claimNext(String nodeId) {
        return claimNext(nodeId, System.currentTimeMillis());
    }

    public Optional<CrawlTask> claimNext(String nodeId, long nowMs) {
        List<CrawlTask> candidates = new ArrayList<>();
        for (CrawlTask task : store.values()) {
            if (task.status() == CrawlTask.Status.PENDING || task.leaseExpired(nowMs, leaseMs)) {
                candidates.add(task);
            }
        }
        candidates.sort(Comparator.comparingLong(CrawlTask::createdAtMs).thenComparingInt(CrawlTask::bookId));
        for (CrawlTask candidate : candidates) {
            if (candidate.status() == CrawlTask.Status.CLAIMED && candidate.attempts() >= maxAttempts) {
                store.replace(candidate.bookId(), candidate,
                        candidate.failed("lease expired " + candidate.attempts() + " times, giving up"));
                continue;
            }
            CrawlTask claimed = candidate.claimed(nodeId, nowMs);
            if (store.replace(candidate.bookId(), candidate, claimed)) {
                return Optional.of(claimed);
            }
        }
        return Optional.empty();
    }

    public boolean complete(CrawlTask claimed) {
        return store.replace(claimed.bookId(), claimed, claimed.done());
    }

    public boolean fail(CrawlTask claimed, String message, boolean retryable) {
        CrawlTask next = retryable && claimed.attempts() < maxAttempts
                ? claimed.backToPending(message)
                : claimed.failed(message);
        return store.replace(claimed.bookId(), claimed, next);
    }

    public Map<CrawlTask.Status, Integer> stats() {
        Map<CrawlTask.Status, Integer> counts = new EnumMap<>(CrawlTask.Status.class);
        for (CrawlTask.Status status : CrawlTask.Status.values()) counts.put(status, 0);
        for (CrawlTask task : store.values()) counts.merge(task.status(), 1, Integer::sum);
        return counts;
    }

    public List<CrawlTask> list(CrawlTask.Status filter, int limit) {
        List<CrawlTask> out = new ArrayList<>();
        for (CrawlTask task : store.values()) {
            if (filter == null || task.status() == filter) out.add(task);
        }
        out.sort(Comparator.comparingLong(CrawlTask::createdAtMs).thenComparingInt(CrawlTask::bookId));
        return limit > 0 && out.size() > limit ? new ArrayList<>(out.subList(0, limit)) : out;
    }

    public int backlog() {
        int n = 0;
        for (CrawlTask task : store.values()) {
            if (task.status() == CrawlTask.Status.PENDING || task.status() == CrawlTask.Status.CLAIMED) n++;
        }
        return n;
    }
}
