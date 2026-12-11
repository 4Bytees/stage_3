package com.fourbytees.index.sqlite;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.BookMetadata;
import com.google.gson.Gson;
import org.sqlite.SQLiteConfig;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

/** Schema and write operations of one SQLite index file (Stage 2 SqliteRepository, without Hazelcast). */
public class SqliteStore {
    static final int BUSY_TIMEOUT_MS = 30_000;

    private final String dbFilePath;
    private final String jdbcUrl;
    private final Properties connectionProps;
    private final Gson gson = new Gson();

    public SqliteStore(String dbFilePath) {
        if (dbFilePath == null || dbFilePath.isBlank()) {
            throw new IllegalArgumentException("SQLite dbFilePath must not be null or blank");
        }
        this.dbFilePath = dbFilePath;
        this.jdbcUrl = "jdbc:sqlite:" + dbFilePath;
        SQLiteConfig cfg = new SQLiteConfig();
        cfg.setBusyTimeout(BUSY_TIMEOUT_MS);
        cfg.setTransactionMode(SQLiteConfig.TransactionMode.IMMEDIATE);
        this.connectionProps = cfg.toProperties();
        init();
    }

    Connection openConnection() throws SQLException {
        return DriverManager.getConnection(jdbcUrl, connectionProps);
    }

    public String path() {
        return dbFilePath;
    }

    private void init() {
        File file = new File(dbFilePath);
        if (file.getParentFile() != null) {
            file.getParentFile().mkdirs();
        }
        try (Connection conn = openConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("PRAGMA busy_timeout=" + BUSY_TIMEOUT_MS + ";");
            stmt.execute("PRAGMA journal_mode=WAL;");
            stmt.execute("PRAGMA synchronous=NORMAL;");
            stmt.execute("CREATE TABLE IF NOT EXISTS books ("
                    + "book_id INTEGER PRIMARY KEY, title TEXT, author TEXT, language TEXT, year INTEGER);");
            stmt.execute("CREATE TABLE IF NOT EXISTS postings ("
                    + "term TEXT, book_id INTEGER, freq INTEGER, positions TEXT, PRIMARY KEY (term, book_id));");
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_postings_term ON postings(term);");
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_postings_book_id ON postings(book_id);");
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to initialize SQLite schema at " + dbFilePath, e);
        }
    }

    /** Idempotent: previous rows of the book are replaced in a single transaction. */
    public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) throws SQLException {
        Objects.requireNonNull(meta, "BookMetadata must not be null");
        try (Connection conn = openConnection()) {
            conn.setAutoCommit(false);
            try {
                try (PreparedStatement delPost = conn.prepareStatement("DELETE FROM postings WHERE book_id = ?");
                     PreparedStatement delBook = conn.prepareStatement("DELETE FROM books WHERE book_id = ?")) {
                    delPost.setInt(1, meta.bookId());
                    delPost.executeUpdate();
                    delBook.setInt(1, meta.bookId());
                    delBook.executeUpdate();
                }
                try (PreparedStatement insBook = conn.prepareStatement(
                        "INSERT INTO books (book_id, title, author, language, year) VALUES (?, ?, ?, ?, ?)")) {
                    insBook.setInt(1, meta.bookId());
                    insBook.setString(2, meta.title());
                    insBook.setString(3, meta.author());
                    insBook.setString(4, meta.language());
                    if (meta.year() != null) {
                        insBook.setInt(5, meta.year());
                    } else {
                        insBook.setNull(5, Types.INTEGER);
                    }
                    insBook.executeUpdate();
                }
                if (postings != null && !postings.isEmpty()) {
                    try (PreparedStatement insPost = conn.prepareStatement(
                            "INSERT INTO postings (term, book_id, freq, positions) VALUES (?, ?, ?, ?)")) {
                        boolean hasValidRows = false;
                        for (Map.Entry<String, List<Integer>> entry : postings.entrySet()) {
                            String term = entry.getKey();
                            List<Integer> positions = entry.getValue();
                            if (term == null || term.isEmpty() || positions == null || positions.isEmpty()) {
                                continue;
                            }
                            insPost.setString(1, term);
                            insPost.setInt(2, meta.bookId());
                            insPost.setInt(3, positions.size());
                            insPost.setString(4, gson.toJson(positions));
                            insPost.addBatch();
                            hasValidRows = true;
                        }
                        if (hasValidRows) {
                            insPost.executeBatch();
                        }
                    }
                }
                conn.commit();
            } catch (SQLException e) {
                try {
                    conn.rollback();
                } catch (SQLException rollbackFailure) {
                    e.addSuppressed(rollbackFailure);
                }
                throw e;
            }
        }
    }

    static void validateSnapshotDatabase(Path candidateDb) throws SQLException {
        if (candidateDb == null || !Files.isRegularFile(candidateDb)) {
            throw new SQLException("Snapshot file does not exist: " + candidateDb);
        }
        SQLiteConfig roCfg = new SQLiteConfig();
        roCfg.setReadOnly(true);
        roCfg.setBusyTimeout(BUSY_TIMEOUT_MS);
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + candidateDb.toAbsolutePath(), roCfg.toProperties());
             Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("PRAGMA quick_check(1);")) {
                if (!rs.next() || !"ok".equalsIgnoreCase(rs.getString(1))) {
                    throw new SQLException("SQLite quick_check failed for snapshot " + candidateDb);
                }
            }
            try (ResultSet rs = stmt.executeQuery(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN ('books', 'postings');")) {
                if (!rs.next() || rs.getInt(1) < 2) {
                    throw new SQLException("Snapshot missing required index schema tables (books, postings): " + candidateDb);
                }
            }
        }
    }

    /**
     * Swaps the whole content of this database with another complete database inside one write
     * transaction. The file is never replaced, so readers' connections stay valid and see either the
     * old or the new content, never a partial index.
     */
    public void replaceContentsFrom(String sourceDbFilePath) throws SQLException {
        if (sourceDbFilePath == null || sourceDbFilePath.isBlank()) {
            throw new IllegalArgumentException("Source SQLite dbFilePath must not be null or blank");
        }
        validateSnapshotDatabase(Path.of(sourceDbFilePath));
        try (Connection conn = openConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("PRAGMA busy_timeout=" + BUSY_TIMEOUT_MS + ";");
            try (PreparedStatement attach = conn.prepareStatement("ATTACH DATABASE ? AS replacement")) {
                attach.setString(1, sourceDbFilePath);
                attach.execute();
            }
            try {
                stmt.execute("BEGIN IMMEDIATE");
                try {
                    stmt.execute("DELETE FROM main.postings");
                    stmt.execute("DELETE FROM main.books");
                    stmt.execute("INSERT INTO main.books (book_id, title, author, language, year) "
                            + "SELECT book_id, title, author, language, year FROM replacement.books");
                    stmt.execute("INSERT INTO main.postings (term, book_id, freq, positions) "
                            + "SELECT term, book_id, freq, positions FROM replacement.postings");
                    stmt.execute("COMMIT");
                } catch (SQLException e) {
                    try {
                        stmt.execute("ROLLBACK");
                    } catch (SQLException rollbackFailure) {
                        e.addSuppressed(rollbackFailure);
                    }
                    throw e;
                }
            } finally {
                try {
                    stmt.execute("DETACH DATABASE replacement");
                } catch (SQLException ignored) {
                    // closing the connection detaches anyway
                }
            }
            stmt.execute("PRAGMA wal_checkpoint(PASSIVE);");
        }
    }

    public int booksCount() {
        try (Connection conn = openConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM books")) {
            return rs.next() ? rs.getInt(1) : 0;
        } catch (SQLException e) {
            throw new StorageException("Failed to count indexed books in SQLite at " + dbFilePath, e);
        }
    }

    public double sizeMb() {
        File file = new File(dbFilePath);
        return file.exists() ? (double) file.length() / (1024 * 1024) : 0.0;
    }

    /** Deletes a database with its WAL, SHM and journal files. All connections must be closed. */
    public static void deleteDatabaseFiles(String dbFilePath) {
        for (String suffix : new String[] {"", "-wal", "-shm", "-journal"}) {
            try {
                Files.deleteIfExists(Path.of(dbFilePath + suffix));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
