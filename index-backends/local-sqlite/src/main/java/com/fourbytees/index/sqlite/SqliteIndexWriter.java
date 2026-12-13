package com.fourbytees.index.sqlite;

import com.fourbytees.common.model.BookMetadata;
import com.fourbytees.common.spi.IndexWriter;
import com.fourbytees.common.spi.RebuildSession;

import java.util.List;
import java.util.Map;
import java.util.UUID;

public class SqliteIndexWriter implements IndexWriter {
    private final SqliteStore store;

    public SqliteIndexWriter(SqliteStore store) {
        this.store = store;
    }

    @Override
    public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) throws Exception {
        store.saveBookIndex(meta, postings);
    }

    @Override
    public RebuildSession beginRebuild() {
        String tmp = store.path() + ".rebuild-" + UUID.randomUUID() + ".tmp";
        SqliteStore replacement = new SqliteStore(tmp);
        return new RebuildSession() {
            @Override
            public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) throws Exception {
                replacement.saveBookIndex(meta, postings);
            }

            @Override
            public void commit() throws Exception {
                try {
                    store.replaceContentsFrom(tmp);
                } finally {
                    cleanup();
                }
            }

            @Override
            public void abort() {
                cleanup();
            }

            private void cleanup() {
                try {
                    SqliteStore.deleteDatabaseFiles(tmp);
                } catch (RuntimeException ignored) {
                }
            }
        };
    }

    @Override
    public int indexedBooksCount() {
        return store.booksCount();
    }

    @Override
    public double sizeMb() {
        return store.sizeMb();
    }
}
