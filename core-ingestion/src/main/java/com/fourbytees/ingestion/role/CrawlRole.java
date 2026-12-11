package com.fourbytees.ingestion.role;

import com.fourbytees.common.config.Env;
import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.model.CrawlTask;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.common.node.TaskLedger;
import com.fourbytees.common.role.Role;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.ingestion.outbox.OutboxService;
import com.fourbytees.ingestion.queue.CrawlTaskQueue;
import com.fourbytees.ingestion.source.BookNotFoundException;
import com.fourbytees.ingestion.source.BookSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class CrawlRole implements Role {
    private static final Logger log = LoggerFactory.getLogger(CrawlRole.class);
    private static final long MIN_POLL_MS = 1L;
    private static final long MIN_OUTBOX_SWEEP_MS = 10L;

    private final NodeIdentity identity;
    private final CrawlTaskQueue queue;
    private final BookSource source;
    private final DocumentStore documents;
    private final OutboxService outbox;
    private final TaskLedger ledger;
    private final String workerId;
    private final String nodeHost;
    private final int threads;
    private final long pollMs;
    private final long outboxSweepMs;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong processed = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final List<Thread> workers = new ArrayList<>();

    public CrawlRole(NodeIdentity identity, CrawlTaskQueue queue, BookSource source, DocumentStore documents,
                     OutboxService outbox, TaskLedger ledger) {
        this(identity, queue, source, documents, outbox, ledger,
                Env.getInt("CRAWL_THREADS", 2), Env.getLong("CRAWL_POLL_MS", 500),
                Env.getLong("OUTBOX_SWEEP_MS", 5000), identity.nodeId(), identity.address());
    }

    public CrawlRole(NodeIdentity identity, CrawlTaskQueue queue, BookSource source, DocumentStore documents,
                     OutboxService outbox, TaskLedger ledger, String workerId, String nodeHost) {
        this(identity, queue, source, documents, outbox, ledger,
                Env.getInt("CRAWL_THREADS", 2), Env.getLong("CRAWL_POLL_MS", 500),
                Env.getLong("OUTBOX_SWEEP_MS", 5000), workerId, nodeHost);
    }

    public CrawlRole(NodeIdentity identity, CrawlTaskQueue queue, BookSource source, DocumentStore documents,
                     OutboxService outbox, TaskLedger ledger, int threads, long pollMs, long outboxSweepMs) {
        this(identity, queue, source, documents, outbox, ledger, threads, pollMs, outboxSweepMs,
                identity.nodeId(), identity.address());
    }

    private CrawlRole(NodeIdentity identity, CrawlTaskQueue queue, BookSource source, DocumentStore documents,
                      OutboxService outbox, TaskLedger ledger, int threads, long pollMs, long outboxSweepMs,
                      String workerId, String nodeHost) {
        this.identity = identity;
        this.queue = queue;
        this.source = source;
        this.documents = documents;
        this.outbox = outbox;
        this.ledger = ledger;
        this.workerId = workerId;
        this.nodeHost = nodeHost;
        this.threads = Math.max(1, threads);
        this.pollMs = Math.max(MIN_POLL_MS, pollMs);
        this.outboxSweepMs = Math.max(MIN_OUTBOX_SWEEP_MS, outboxSweepMs);
    }

    @Override public String name() { return SystemConstants.ROLE_CRAWL; }

    @Override public boolean isRunning() { return running.get(); }

    @Override
    public synchronized void start() {
        if (!running.compareAndSet(false, true)) return;
        for (int i = 0; i < threads; i++) {
            Thread t = new Thread(this::loop, "crawl-" + i);
            t.setDaemon(true);
            workers.add(t);
            t.start();
        }
        Thread sweeper = new Thread(this::sweepLoop, "crawl-outbox-sweeper");
        sweeper.setDaemon(true);
        workers.add(sweeper);
        sweeper.start();
        log.info("Role crawl started with {} threads", threads);
    }

    @Override
    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) return;
        for (Thread t : workers) t.interrupt();
        boolean interrupted = false;
        for (Thread t : workers) {
            try {
                t.join(3000);
            } catch (InterruptedException e) {
                interrupted = true;
                break;
            }
        }
        workers.clear();
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        log.info("Role crawl stopped");
    }

    @Override
    public Map<String, Object> status() {
        return Map.of("running", isRunning(), "threads", threads, "processed", processed.get(),
                "failed", failed.get(), "backlog", queue.backlog());
    }

    private void loop() {
        while (running.get()) {
            try {
                Optional<CrawlTask> claimed = queue.claimNext(identity.nodeId());
                if (claimed.isEmpty()) {
                    Thread.sleep(pollMs);
                    continue;
                }
                execute(claimed.get());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                log.warn("Crawl loop error: {}", e.toString());
                sleepQuietly(pollMs);
            }
        }
    }

    private void sweepLoop() {
        while (running.get()) {
            try {
                Thread.sleep(outboxSweepMs);
                if (!running.get()) {
                    return;
                }
                int n = outbox.publishPending();
                if (n > 0) log.info("Outbox sweeper published {} pending events", n);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                log.warn("Outbox sweep error: {}", e.toString());
            }
        }
    }

    void execute(CrawlTask task) {
        log.info("Crawl task started worker_id={} node_host={} book_id={} task_id={}",
                workerId, nodeHost, task.bookId(), task.taskId());
        try (TaskLedger.Scope scope = ledger.begin(SystemConstants.TASK_CRAWL, task.bookId(), task.taskId())) {
            try {
                if (!documents.exists(task.bookId())) {
                    BookSource.Fetched fetched = source.fetch(task.bookId());
                    documents.saveIfAbsent(task.bookId(), fetched.header(), fetched.body(), identity.nodeId());
                    scope.detail("downloaded");
                } else {
                    scope.detail("document already stored");
                }
                boolean published = outbox.publish(task.bookId());
                if (!published) {
                    scope.detail("publish_pending (broker unavailable; outbox will retry)");
                    log.warn("Crawl stored book but publication is publish_pending worker_id={} node_host={} book_id={} task_id={}",
                            workerId, nodeHost, task.bookId(), task.taskId());
                }
                if (!queue.complete(task)) {
                    scope.detail("lease lost before completion (another node took over)");
                }
                processed.incrementAndGet();
                log.info("Crawl task completed worker_id={} node_host={} book_id={} task_id={} published={}",
                        workerId, nodeHost, task.bookId(), task.taskId(), published);
            } catch (BookNotFoundException e) {
                scope.fail(e.getMessage());
                queue.fail(task, e.getMessage(), false);
                failed.incrementAndGet();
            } catch (InterruptedException e) {
                scope.fail("interrupted");
                queue.fail(task, "interrupted", true);
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                scope.fail(e.toString());
                queue.fail(task, e.toString(), true);
                failed.incrementAndGet();
                log.warn("Crawl of book {} failed: {}", task.bookId(), e.toString());
                log.warn("Crawl task failed worker_id={} node_host={} book_id={} task_id={}",
                        workerId, nodeHost, task.bookId(), task.taskId());
            }
        }
    }

    private static void sleepQuietly(long ms) {
        if (ms <= 0L) {
            return;
        }
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
