package com.fourbytees.index.sqlite;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.BookMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqliteSearchBackendTest {
    @TempDir
    Path tempDir;

    @Test
    void emptyPageStillReportsGlobalMatchCountIncludingLimitZero() throws Exception {
        String databasePath = tempDir.resolve("empty-page.db").toString();
        SqliteStore store = new SqliteStore(databasePath);
        store.saveBookIndex(new BookMetadata(1, "First", "Jane Austen", "en", 1813),
                Map.of("novel", List.of(1)));
        store.saveBookIndex(new BookMetadata(2, "Second", "Jane Austen", "en", 1814),
                Map.of("novel", List.of(1)));
        SqliteSearchBackend backend = new SqliteSearchBackend(databasePath, 1);
        try {
            var pastEnd = backend.search("novel", null, null, null, 10, 5);
            assertEquals(0, pastEnd.books().size());
            assertEquals(2, pastEnd.total());

            var limitZero = backend.search("novel", null, null, null, 0, 0);
            assertEquals(0, limitZero.books().size());
            assertEquals(2, limitZero.total());
        } finally {
            backend.close();
        }
    }

    @Test
    void authorFilterMatchesUnicodeQuotesWildcardsAndRejectsSqlInjection() throws Exception {
        String databasePath = tempDir.resolve("literal-author.db").toString();
        SqliteStore store = new SqliteStore(databasePath);
        store.saveBookIndex(new BookMetadata(1, "Literal", "Jane O'Brien 100%_\\ Doe", "en", 1813),
                Map.of("novel", List.of(1)));
        store.saveBookIndex(new BookMetadata(2, "Wildcard", "Jane O'Brien 100XX\\Y Doe", "en", 1814),
                Map.of("novel", List.of(1)));
        store.saveBookIndex(new BookMetadata(3, "Germinal", "Émile Zola", "fr", 1885),
                Map.of("novel", List.of(1)));
        store.saveBookIndex(new BookMetadata(4, "Cien Años", "Gabriel García Márquez", "es", 1967),
                Map.of("novel", List.of(1)));
        SqliteSearchBackend backend = new SqliteSearchBackend(databasePath, 1);
        try {
            var literal = backend.search("novel", "O'Brien 100%_\\", null, null, 0, 10);
            assertEquals(1, literal.total());
            assertEquals(1, literal.books().get(0).getBook_id());

            var unicodeLower = backend.search("novel", "émile", null, null, 0, 10);
            assertEquals(1, unicodeLower.total());
            assertEquals(3, unicodeLower.books().get(0).getBook_id());

            var unicodeUpper = backend.search("novel", "GARCÍA", null, null, 0, 10);
            assertEquals(1, unicodeUpper.total());
            assertEquals(4, unicodeUpper.books().get(0).getBook_id());

            var sqli = backend.search("novel", "' OR 1=1 --", null, null, 0, 10);
            assertEquals(0, sqli.total());
            assertTrue(sqli.books().isEmpty());
        } finally {
            backend.close();
        }
    }

    @Test
    void snapshotStoreAndVersionTrackerThrowStorageExceptionInsteadOfSwallowingIoErrors() throws Exception {
        SnapshotStore snapStore = new SnapshotStore(tempDir.resolve("snaps").toString());
        assertThrows(IllegalArgumentException.class, () -> snapStore.size(-1));
        assertThrows(IllegalArgumentException.class, () -> snapStore.sha256Of(-1));
        assertEquals(-1L, snapStore.size(99));
        assertTrue(snapStore.sha256Of(99).isEmpty());

        Files.createDirectories(snapStore.dir().resolve("metadata_v5.db"));
        Files.createDirectories(snapStore.dir().resolve("metadata_v5.db.sha256"));
        assertThrows(StorageException.class, () -> snapStore.size(5));
        assertThrows(StorageException.class, () -> snapStore.sha256Of(5));

        Path corruptVersionFile = tempDir.resolve("broken.db.version");
        Files.writeString(corruptVersionFile, "not-a-valid-version");
        assertThrows(StorageException.class, () -> new LocalVersionTracker(tempDir.resolve("broken.db").toString()));

        Path badDb = tempDir.resolve("bad-search.db");
        Files.writeString(badDb, "this is not a sqlite database");
        SqliteSearchBackend badBackend = new SqliteSearchBackend(badDb.toString(), 1);
        try {
            assertThrows(StorageException.class, () -> badBackend.search("novel", null, null, null, 0, 10));
        } finally {
            badBackend.close();
        }
    }

    @Test
    void concurrentReadsDuringRepeatedSnapshotSwapsAndPoolReloadsNeverFail() throws Exception {
        Path dbPath = tempDir.resolve("concurrent-swap.db");
        Path snapA = tempDir.resolve("snap-a.db");
        Path snapB = tempDir.resolve("snap-b.db");

        SqliteStore live = new SqliteStore(dbPath.toString());
        live.saveBookIndex(new BookMetadata(1, "Init", "Author", "en", 1900), Map.of("ocean", List.of(1)));

        SqliteStore storeA = new SqliteStore(snapA.toString());
        storeA.saveBookIndex(new BookMetadata(10, "Snap A", "Author", "en", 1950), Map.of("ocean", List.of(1, 2)));
        SqliteStore storeB = new SqliteStore(snapB.toString());
        storeB.saveBookIndex(new BookMetadata(20, "Snap B", "Author", "es", 2000), Map.of("ocean", List.of(1, 2, 3)));

        SqliteSearchBackend backend = new SqliteSearchBackend(dbPath.toString(), 2);
        java.util.concurrent.atomic.AtomicBoolean stop = new java.util.concurrent.atomic.AtomicBoolean(false);
        java.util.concurrent.atomic.AtomicReference<Throwable> error = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(4);
        java.util.List<java.util.concurrent.Future<?>> futures = new java.util.ArrayList<>();

        for (int i = 0; i < 4; i++) {
            futures.add(pool.submit(() -> {
                try {
                    while (!stop.get()) {
                        var res = backend.search("ocean", null, null, null, 0, 10);
                        assertEquals(1, res.total());
                        assertEquals(1, res.books().size());
                    }
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                }
            }));
        }

        try {
            for (int round = 0; round < 8; round++) {
                String source = (round % 2 == 0) ? snapA.toAbsolutePath().toString() : snapB.toAbsolutePath().toString();
                live.replaceContentsFrom(source);
                backend.reloadPool();
                backend.markServedVersion(round + 1L);
                Thread.sleep(15L);
            }
        } finally {
            stop.set(true);
            for (var f : futures) {
                f.get(10, java.util.concurrent.TimeUnit.SECONDS);
            }
            pool.shutdownNow();
            backend.close();
        }
        assertTrue(error.get() == null, "concurrent reads failed during snapshot reload: " + error.get());
        assertThrows(StorageException.class, () -> backend.search("ocean", null, null, null, 0, 10));
    }
}
