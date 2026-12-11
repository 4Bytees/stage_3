package com.fourbytees.worker;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.model.CrawlTask;
import com.fourbytees.common.model.DocumentRecord;
import com.fourbytees.common.model.LedgerEntry;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.common.node.TaskLedger;
import com.fourbytees.common.spi.BackendContext;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.spi.IndexBackend;
import com.fourbytees.common.spi.IndexBackendFactory;
import com.fourbytees.common.spi.SnapshotSupport;
import com.fourbytees.common.store.FileDocumentStore;
import com.fourbytees.common.store.KvDocumentStore;
import com.fourbytees.indexing.config.IndexingConfig;
import com.fourbytees.indexing.messaging.BookDownloadedHandler;
import com.fourbytees.indexing.role.IndexRole;
import com.fourbytees.indexing.service.BookIndexedPublisher;
import com.fourbytees.indexing.service.IndexRebuilder;
import com.fourbytees.indexing.service.IndexingOrchestrator;
import com.fourbytees.ingestion.outbox.OutboxService;
import com.fourbytees.ingestion.queue.CrawlTaskQueue;
import com.fourbytees.ingestion.role.CrawlRole;
import com.fourbytees.ingestion.source.BookSource;
import com.fourbytees.search.role.SearchRole;
import com.fourbytees.worker.config.WorkerConfig;
import com.fourbytees.worker.discovery.ConsulServiceRegistrar;
import com.fourbytees.worker.http.WorkerRoutes;
import com.fourbytees.worker.role.RoleManager;
import io.javalin.Javalin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.util.ServiceLoader;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public final class WorkerApp {
    private static final Logger log = LoggerFactory.getLogger(WorkerApp.class);

    private final WorkerConfig config;
    private final NodeIdentity identity;
    private final Coordination coordination;
    private final JmsSupplier jms;
    private final IndexBackend backend;
    private final SnapshotSupport snapshotSupport;
    private final RoleManager roles;
    private final TaskLedger ledger;
    private final CrawlTaskQueue queue;
    private final DocumentStore documents;
    private final IndexRebuilder rebuilder;
    private final IndexingOrchestrator orchestrator;
    private final SearchRole searchRole;
    private final CrawlRole crawlRole;
    private final IndexRole indexRole;
    private final OutboxService outbox;
    private final AtomicLong lastFreshnessMs = new AtomicLong(-1L);
    private final ConsulServiceRegistrar consulRegistrar;
    private final long consulReconcileIntervalMs;
    private final Object consulLock = new Object();
    private volatile boolean consulRegistered;
    private volatile boolean httpStarted;
    private volatile boolean stopped;
    private volatile ScheduledExecutorService consulSyncLoop;
    private volatile ScheduledExecutorService publishLoop;
    private volatile Javalin javalin;

    public WorkerApp(WorkerConfig config, NodeIdentity identity, Coordination coordination, Object clusterHandle,
                     JmsSupplier jms, BookSource bookSource) throws Exception {
        this(config, identity, coordination, clusterHandle, jms, bookSource, 2_000L);
    }

    WorkerApp(WorkerConfig config, NodeIdentity identity, Coordination coordination, Object clusterHandle,
              JmsSupplier jms, BookSource bookSource, long consulReconcileIntervalMs) throws Exception {
        this.config = config;
        this.identity = identity;
        this.coordination = coordination;
        this.jms = jms;
        this.consulReconcileIntervalMs = Math.max(100L, consulReconcileIntervalMs);
        if (!config.strictReady) {
            log.warn("READY_STRICT=false is deprecated and does not disable index-version readiness checks");
        }
        this.consulRegistrar = config.consulEnabled
                ? new ConsulServiceRegistrar(config.consulHost, config.consulPort,
                "search-worker", effectiveWorkerId(), config.advertiseHost, config.advertisePort)
                : null;

        this.ledger = new TaskLedger(identity, coordination.<String, LedgerEntry>map(SystemConstants.MAP_TASK_LEDGER));
        this.documents = createDocumentStore();
        this.backend = createBackend(clusterHandle);
        this.snapshotSupport = backend.extension(SnapshotSupport.class)
                .map(SnapshotSupport.class::cast)
                .orElse(null);

        var bookState = coordination.<Integer, String>map(SystemConstants.MAP_BOOK_STATE);
        this.queue = new CrawlTaskQueue(coordination.<Integer, CrawlTask>map(SystemConstants.MAP_CRAWL_TASKS),
                config.crawlLeaseMs, config.crawlMaxAttempts);
        this.outbox = new OutboxService(documents, bookState,
                coordination.keyedLock(SystemConstants.LOCKS_PUBLISH), jms.sender(),
                effectiveWorkerId(), effectiveNodeHost());
        this.crawlRole = new CrawlRole(identity, queue, bookSource, documents, outbox, ledger,
                effectiveWorkerId(), effectiveNodeHost());

        IndexingConfig indexingConfig = new IndexingConfig();
        BookIndexedPublisher publisher = new BookIndexedPublisher(
                coordination.<String, String>map(SystemConstants.MAP_BOOK_INDEXED_OUTBOX),
                coordination.keyedLock(SystemConstants.MAP_BOOK_INDEXED_OUTBOX), jms.sender(),
                indexingConfig.bookIndexedPublishAttempts, indexingConfig.bookIndexedRetryDelayMs);
        this.orchestrator = new IndexingOrchestrator(indexingConfig, coordination, documents, backend.writer(),
                publisher, ledger, identity.nodeId());

        String sourcePath = snapshotSupport != null ? snapshotSupport.sourcePath() : null;
        String publicUrl = config.snapshotBaseUrl();
        IndexRebuilder.SnapshotPublisher snapshotPublisher = snapshotSupport == null
                ? null
                : (version, path, publishedAtMs) -> snapshotSupport.publishSnapshot(version, path, publishedAtMs, publicUrl);

        this.rebuilder = new IndexRebuilder(backend.writer(), coordination, orchestrator, indexingConfig.workerThreads,
                indexingConfig.writerLockLeaseMs, indexingConfig.rebuildLockLeaseMs, ledger,
                sourcePath, snapshotPublisher);
        BookDownloadedHandler handler = new BookDownloadedHandler(orchestrator,
                coordination.<Integer, Integer>map(SystemConstants.MAP_BOOK_RETRIES), bookState, indexingConfig,
                effectiveWorkerId(), effectiveNodeHost());
        this.indexRole = new IndexRole(indexingConfig, jms, handler, orchestrator);

        Runnable syncTask = snapshotSupport == null
                ? null
                : snapshotSupport.createSyncTask(identity.nodeId(), lastFreshnessMs);
        this.searchRole = new SearchRole(syncTask, 1000L);

        this.roles = new RoleManager(identity.nodeId(),
                coordination.<String, String>map(SystemConstants.MAP_ROLE_ASSIGNMENTS));
        roles.register(crawlRole);
        roles.register(indexRole);
        roles.register(searchRole);
        roles.addChangeListener(active -> syncConsulWithSearchRole(active.contains(SystemConstants.ROLE_SEARCH), 1));
    }

    private DocumentStore createDocumentStore() {
        if ("file".equalsIgnoreCase(config.documentStore)) {
            return new FileDocumentStore(Path.of(config.datalakePath));
        }
        return new KvDocumentStore(coordination,
                "hazelcast-imap (RAM, synchronous backups; documents are lost if every replica stops)");
    }

    private IndexBackend createBackend(Object clusterHandle) throws Exception {
        StringBuilder available = new StringBuilder();
        for (IndexBackendFactory factory : ServiceLoader.load(IndexBackendFactory.class)) {
            if (factory.name().equalsIgnoreCase(config.indexBackend)) {
                return factory.create(new BackendContext(identity.nodeId(), coordination, clusterHandle));
            }
            available.append(factory.name()).append(' ');
        }
        throw new IllegalStateException("No IndexBackendFactory named '" + config.indexBackend
                + "'. Available: " + available);
    }

    public void start() {
        stopped = false;
        javalin = Javalin.create(cfg -> cfg.showJavalinBanner = false);
        new WorkerRoutes(config, identity, coordination, roles, ledger, queue, documents, outbox, orchestrator,
                rebuilder, backend, searchRole, jms, snapshotSupport, lastFreshnessMs).register(javalin);
        roles.watchAssignments();
        roles.setRoles(config.initialRoles);
        javalin.start(config.port);
        httpStarted = true;
        startPublishLoop();
        if (consulRegistrar != null) {
            syncConsulWithSearchRole(roles.isActive(SystemConstants.ROLE_SEARCH), 3);
            startConsulReconcileLoop();
        }
        log.info("Worker {} listening on port {} with roles {} (index backend {}, documents: {})",
                effectiveWorkerId(), config.port, roles.activeRoles(), backend.name(), documents.describe());
    }

    private void startConsulReconcileLoop() {
        consulSyncLoop = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "consul-reconciler");
            t.setDaemon(true);
            return t;
        });
        consulSyncLoop.scheduleWithFixedDelay(() -> {
            if (stopped) return;
            syncConsulWithSearchRole(roles.isActive(SystemConstants.ROLE_SEARCH), 1);
        }, consulReconcileIntervalMs, consulReconcileIntervalMs, TimeUnit.MILLISECONDS);
    }

    private void syncConsulWithSearchRole(boolean searchActive, int maxAttempts) {
        if (consulRegistrar == null || !httpStarted || stopped) {
            return;
        }
        synchronized (consulLock) {
            if (stopped) return;
            if (searchActive && !consulRegistered) {
                for (int attempt = 1; attempt <= Math.max(1, maxAttempts); attempt++) {
                    if (stopped || !roles.isActive(SystemConstants.ROLE_SEARCH)) return;
                    try {
                        consulRegistrar.register();
                        consulRegistered = true;
                        log.info("Registered worker {} in Consul (search role active)", effectiveWorkerId());
                        return;
                    } catch (RuntimeException e) {
                        log.warn("Consul register attempt {}/{} failed for worker {}: {}",
                                attempt, maxAttempts, effectiveWorkerId(), e.toString());
                        if (attempt < maxAttempts) {
                            try {
                                Thread.sleep(250L * attempt);
                            } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                                return;
                            }
                        }
                    }
                }
            } else if (!searchActive && consulRegistered) {
                try {
                    consulRegistrar.deregister();
                    consulRegistered = false;
                    log.info("Deregistered worker {} from Consul (search role inactive)", effectiveWorkerId());
                } catch (RuntimeException e) {
                    log.warn("Could not deregister worker {} from Consul on role change: {}",
                            effectiveWorkerId(), e.toString());
                }
            }
        }
    }

    private void startPublishLoop() {
        if (snapshotSupport == null || snapshotSupport.autoPublishIntervalMs() <= 0) {
            return;
        }
        long intervalMs = snapshotSupport.autoPublishIntervalMs();
        publishLoop = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "snapshot-publisher");
            t.setDaemon(true);
            return t;
        });
        publishLoop.scheduleWithFixedDelay(() -> {
            try {
                if (stopped || !roles.isActive(SystemConstants.ROLE_INDEX)) return;
                if (coordination.indexVersion().current() <= snapshotSupport.publishedSnapshotVersion()) return;
                rebuilder.rebuild();
            } catch (IndexRebuilder.RebuildInProgressException e) {
                // another node is publishing: fine
            } catch (Exception e) {
                if (!stopped) {
                    log.warn("Automatic snapshot publication failed: {}", e.toString());
                }
            }
        }, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        log.info("Automatic snapshot publisher every {} ms", intervalMs);
    }

    public void stop() {
        stopped = true;
        shutdownExecutor(consulSyncLoop, 1_000L);
        shutdownExecutor(publishLoop, 2_000L);
        synchronized (consulLock) {
            if (consulRegistered && consulRegistrar != null) {
                try {
                    consulRegistrar.deregister();
                } catch (RuntimeException e) {
                    log.warn("Could not deregister worker {} from Consul: {}", effectiveWorkerId(), e.toString());
                }
                consulRegistered = false;
            }
        }
        runQuietly("roles.stopAll", roles::stopAll);
        Javalin server = javalin;
        if (server != null) {
            runQuietly("javalin.stop", server::stop);
        }
        runQuietly("rebuilder.shutdown", rebuilder::shutdown);
        runQuietly("backend.close", backend::close);
        runQuietly("jms.close", jms::close);
    }

    private static void shutdownExecutor(ScheduledExecutorService executor, long awaitMs) {
        if (executor == null) {
            return;
        }
        executor.shutdownNow();
        try {
            executor.awaitTermination(awaitMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void runQuietly(String step, Runnable action) {
        try {
            action.run();
        } catch (RuntimeException e) {
            log.warn("Error during worker shutdown step {}: {}", step, e.toString());
        }
    }

    boolean isPublishLoopActive() {
        ScheduledExecutorService pubLoop = publishLoop;
        return pubLoop != null && !pubLoop.isShutdown();
    }

    boolean isConsulRegistered() {
        return consulRegistered;
    }

    private String effectiveWorkerId() {
        return config.workerId.isBlank() ? identity.nodeId() : config.workerId;
    }

    private String effectiveNodeHost() {
        if (!config.nodeHost.isBlank()) return config.nodeHost;
        return identity.address() == null || identity.address().isBlank() ? identity.hostname() : identity.address();
    }

    public RoleManager roles() { return roles; }

    public CrawlTaskQueue queue() { return queue; }

    public DocumentStore documents() { return documents; }

    public TaskLedger ledger() { return ledger; }

    public IndexBackend backend() { return backend; }

    public int port() { return config.port; }
}