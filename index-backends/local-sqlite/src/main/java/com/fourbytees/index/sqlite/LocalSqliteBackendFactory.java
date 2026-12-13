package com.fourbytees.index.sqlite;

import com.fourbytees.common.config.Env;
import com.fourbytees.common.spi.BackendContext;
import com.fourbytees.common.spi.IndexBackend;
import com.fourbytees.common.spi.IndexBackendFactory;
import com.fourbytees.common.spi.IndexWriter;
import com.fourbytees.common.spi.SearchBackend;
import com.fourbytees.common.spi.SnapshotSupport;

import java.nio.file.Path;
import java.util.Optional;

/** {@code INDEX_BACKEND=local-sqlite}: one SQLite file per node ({@code SQLITE_DB_PATH}). */
public class LocalSqliteBackendFactory implements IndexBackendFactory {
    public static final String NAME = "local-sqlite";

    public record LocalSqliteExtras(
            String dbPath,
            SnapshotStore snapshotStore,
            SnapshotSyncService snapshotSyncService,
            SqliteSearchBackend sqliteReader
    ) {}

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public IndexBackend create(BackendContext context) {
        String path = Env.get("SQLITE_DB_PATH", "./data/index.db");
        int pool = Env.getInt("SQLITE_READ_POOL", 4);
        String snapshotDir = Env.get("SNAPSHOT_DIR", defaultSnapshotDir(path));
        String snapshotUrlTemplate = Env.get("SNAPSHOT_URL_TEMPLATE", "");

        SqliteStore store = new SqliteStore(path);
        SqliteIndexWriter writer = new SqliteIndexWriter(store);
        SqliteSearchBackend reader = new SqliteSearchBackend(path, pool);
        SnapshotStore snapshotStore = new SnapshotStore(snapshotDir);
        SnapshotSyncService syncService = new SnapshotSyncService(store, reader, snapshotUrlTemplate);
        LocalSqliteExtras extras = new LocalSqliteExtras(path, snapshotStore, syncService, reader);
        SqliteSnapshotBootstrapper snapshotSupport = new SqliteSnapshotBootstrapper(
                path, snapshotStore, syncService, reader, context.coordination());

        return new IndexBackend() {
            @Override public String name() { return NAME; }
            @Override public IndexWriter writer() { return writer; }
            @Override public SearchBackend reader() { return reader; }
            @Override
            public Optional<Object> extension(Class<?> type) {
                if (type == null) {
                    return Optional.empty();
                }
                if (type.isInstance(snapshotSupport)) {
                    return Optional.of(snapshotSupport);
                }
                if (type.isInstance(extras)) {
                    return Optional.of(extras);
                }
                return Optional.empty();
            }
            @Override public void close() { reader.close(); }
        };
    }

    private static String defaultSnapshotDir(String dbPath) {
        Path p = Path.of(dbPath).toAbsolutePath().getParent();
        if (p == null) {
            return "./data/snapshots";
        }
        return p.resolve("snapshots").toString();
    }
}
