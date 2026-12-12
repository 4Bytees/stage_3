package com.fourbytees.index.sqlite;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.Book;
import com.fourbytees.common.model.SearchResult;
import com.fourbytees.common.parser.BodyTokenizer;
import com.fourbytees.common.spi.SearchBackend;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.sqlite.Function;
import org.sqlite.SQLiteConfig;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Read side over SQLite. Stage 2 opened a new connection for every query; here a small pool of
 * persistent read-only connections is reused, removing the open/close and schema-parse cost from the
 * hot path. A connection that throws is discarded and replaced lazily.
 *
 * <p>Ranking: single term, {@code freq DESC, book_id ASC} (same as Stage 2; the IDF factor is
 * constant for a single term so this is the exact TF-IDF order).</p>
 */
public class SqliteSearchBackend implements SearchBackend, AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(SqliteSearchBackend.class);

    private static final String SEARCH_SQL = """
            SELECT b.book_id, b.title, b.author, b.language, b.year, p.freq, COUNT(*) OVER() AS total_matches
            FROM postings p
            JOIN books b ON p.book_id = b.book_id
            WHERE p.term = ?
              AND (? IS NULL OR UNICODE_CONTAINS(b.author, ?) = 1)
              AND (? IS NULL OR LOWER(b.language) = ?)
              AND (? IS NULL OR b.year = ?)
            ORDER BY p.freq DESC, b.book_id ASC
            LIMIT ? OFFSET ?
            """;

    private static final String COUNT_SQL = """
            SELECT COUNT(*)
            FROM postings p
            JOIN books b ON p.book_id = b.book_id
            WHERE p.term = ?
              AND (? IS NULL OR UNICODE_CONTAINS(b.author, ?) = 1)
              AND (? IS NULL OR LOWER(b.language) = ?)
              AND (? IS NULL OR b.year = ?)
            """;

    private record PooledConnection(Connection conn, long generation) {}

    private final String jdbcUrl;
    private final java.util.Properties props;
    private final Object poolLock = new Object();
    private final Deque<PooledConnection> idle = new ArrayDeque<>();
    private final int poolSize;
    private int activeCount = 0;
    private long poolGeneration = 0L;
    private final LocalVersionTracker versionTracker;
    private volatile boolean closed;

    public SqliteSearchBackend(String dbPath, int poolSize) {
        this.jdbcUrl = "jdbc:sqlite:" + dbPath;
        SQLiteConfig config = new SQLiteConfig();
        config.setReadOnly(true);
        config.setBusyTimeout(SqliteStore.BUSY_TIMEOUT_MS);
        this.props = config.toProperties();
        this.poolSize = Math.max(1, poolSize);
        this.versionTracker = new LocalVersionTracker(dbPath);
    }

    private PooledConnection borrow() throws SQLException {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (true) {
            long openGen = -1L;
            List<Connection> staleToClose = null;
            synchronized (poolLock) {
                if (closed) {
                    throw new SQLException("SQLite search backend is closed");
                }
                while (!idle.isEmpty()) {
                    PooledConnection candidate = idle.pollFirst();
                    if (candidate.generation() == poolGeneration && !isClosedQuietly(candidate.conn())) {
                        return candidate;
                    }
                    activeCount--;
                    if (staleToClose == null) {
                        staleToClose = new ArrayList<>();
                    }
                    staleToClose.add(candidate.conn());
                }
                if (activeCount < poolSize) {
                    activeCount++;
                    openGen = poolGeneration;
                } else {
                    long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
                    if (remainingMs <= 0L) {
                        throw new SQLException("Timed out waiting for a read-only SQLite connection");
                    }
                    try {
                        poolLock.wait(remainingMs);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new SQLException("Interrupted while waiting for a SQLite connection", e);
                    }
                }
            }
            closeQuietlyAll(staleToClose);
            if (openGen >= 0L) {
                try {
                    return new PooledConnection(openConnection(), openGen);
                } catch (SQLException | RuntimeException e) {
                    synchronized (poolLock) {
                        activeCount--;
                        poolLock.notifyAll();
                    }
                    throw e;
                }
            }
        }
    }

    private void giveBack(PooledConnection pooled, boolean healthy) {
        if (pooled == null) return;
        boolean keep = false;
        synchronized (poolLock) {
            if (healthy && !closed && pooled.generation() == poolGeneration && !isClosedQuietly(pooled.conn())) {
                idle.addLast(pooled);
                keep = true;
            } else {
                activeCount--;
            }
            poolLock.notifyAll();
        }
        if (!keep) {
            closeQuietly(pooled.conn());
        }
    }

    private static boolean isClosedQuietly(Connection conn) {
        try {
            return conn == null || conn.isClosed();
        } catch (SQLException e) {
            return true;
        }
    }

    private static void closeQuietly(Connection conn) {
        if (conn == null) return;
        try {
            conn.close();
        } catch (SQLException ignored) {
            // already closed or broken
        }
    }

    private static void closeQuietlyAll(List<Connection> conns) {
        if (conns == null) return;
        for (Connection c : conns) {
            closeQuietly(c);
        }
    }

    @FunctionalInterface
    private interface Work<T> {
        T run(Connection conn) throws SQLException;
    }

    private Connection openConnection() throws SQLException {
        Connection conn = DriverManager.getConnection(jdbcUrl, props);
        try {
            Function.create(conn, "UNICODE_CONTAINS", new Function() {
                @Override
                protected void xFunc() throws SQLException {
                    if (args() != 2) {
                        result(0);
                        return;
                    }
                    String haystack = value_text(0);
                    String needle = value_text(1);
                    if (haystack == null || needle == null) {
                        result(0);
                        return;
                    }
                    result(haystack.toLowerCase(Locale.ROOT).contains(needle) ? 1 : 0);
                }
            });
            return conn;
        } catch (SQLException | RuntimeException e) {
            try {
                conn.close();
            } catch (SQLException ignored) {
                // closing partially initialized connection
            }
            throw e;
        }
    }

    private <T> T withConnection(Work<T> work) {
        PooledConnection pooled = null;
        boolean healthy = false;
        try {
            pooled = borrow();
            T out = work.run(pooled.conn());
            healthy = true;
            return out;
        } catch (SQLException e) {
            throw new StorageException("SQLite query failed against " + jdbcUrl, e);
        } finally {
            giveBack(pooled, healthy);
        }
    }

    /**
     * Advances the pool generation and closes idle connections so subsequent reads open fresh
     * connections on swapped snapshot content while in-flight queries finish safely and retire on return.
     */
    public void reloadPool() {
        List<Connection> toClose;
        synchronized (poolLock) {
            poolGeneration++;
            toClose = new ArrayList<>(idle.size());
            while (!idle.isEmpty()) {
                toClose.add(idle.pollFirst().conn());
                activeCount--;
            }
            poolLock.notifyAll();
        }
        closeQuietlyAll(toClose);
    }

    public void markServedVersion(long version) {
        versionTracker.markApplied(version);
    }

    public long lastAppliedAtEpochMs() {
        return versionTracker.appliedAtEpochMs();
    }

    public String lastAppliedAtIso() {
        return versionTracker.appliedAtIso();
    }

    @Override
    public SearchResult search(String rawQuery, String authorFilter, String languageFilter, Integer yearFilter,
                               int offset, int limit) {
        Optional<String> term = BodyTokenizer.normalizeQueryTerm(rawQuery);
        if (term.isEmpty()) {
            return new SearchResult(Collections.emptyList(), 0);
        }
        String authorNeedle = authorFilter != null && !authorFilter.isBlank()
                ? authorFilter.trim().toLowerCase(Locale.ROOT) : null;
        String lang = languageFilter != null && !languageFilter.isBlank()
                ? languageFilter.trim().toLowerCase(Locale.ROOT) : null;
        int safeOffset = Math.max(0, offset);
        int safeLimit = limit < 0 ? -1 : limit;

        return withConnection(conn -> {
            List<Book> books = new ArrayList<>();
            int total = 0;
            try (PreparedStatement ps = conn.prepareStatement(SEARCH_SQL)) {
                bindFilters(ps, term.get(), authorNeedle, lang, yearFilter);
                ps.setInt(8, safeLimit);
                ps.setInt(9, safeOffset);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        if (total == 0) total = rs.getInt("total_matches");
                        books.add(readBook(rs));
                    }
                }
            }
            if (books.isEmpty() && (safeOffset > 0 || safeLimit == 0)) {
                // Empty page (past the end or limit == 0): still report exact global match count.
                try (PreparedStatement ps = conn.prepareStatement(COUNT_SQL)) {
                    bindFilters(ps, term.get(), authorNeedle, lang, yearFilter);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) total = rs.getInt(1);
                    }
                }
            }
            return new SearchResult(books, total);
        });
    }

    private static void bindFilters(PreparedStatement ps, String term, String authorNeedle, String lang,
                                    Integer year) throws SQLException {
        ps.setString(1, term);
        ps.setString(2, authorNeedle);
        ps.setString(3, authorNeedle);
        ps.setString(4, lang);
        ps.setString(5, lang);
        if (year != null) {
            ps.setInt(6, year);
            ps.setInt(7, year);
        } else {
            ps.setNull(6, Types.INTEGER);
            ps.setNull(7, Types.INTEGER);
        }
    }

    private static Book readBook(ResultSet rs) throws SQLException {
        Integer year = rs.getObject("year") != null ? rs.getInt("year") : null;
        return new Book(rs.getInt("book_id"), rs.getString("title"), rs.getString("author"),
                rs.getString("language"), year);
    }

    @Override
    public Optional<Book> getBookById(int bookId) {
        return withConnection(conn -> {
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT book_id, title, author, language, year FROM books WHERE book_id = ?")) {
                ps.setInt(1, bookId);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? Optional.of(readBook(rs)) : Optional.<Book>empty();
                }
            }
        });
    }

    @Override
    public List<String> availableLanguages() {
        return withConnection(conn -> {
            List<String> out = new ArrayList<>();
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT DISTINCT language FROM books "
                         + "WHERE language IS NOT NULL AND language != '' ORDER BY language ASC")) {
                while (rs.next()) out.add(rs.getString(1));
            }
            return out;
        });
    }

    @Override
    public List<Integer> availableYears() {
        return withConnection(conn -> {
            List<Integer> out = new ArrayList<>();
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT DISTINCT year FROM books "
                         + "WHERE year IS NOT NULL AND year > 0 ORDER BY year ASC")) {
                while (rs.next()) out.add(rs.getInt(1));
            }
            return out;
        });
    }

    @Override
    public boolean isHealthy() {
        try {
            return withConnection(conn -> {
                try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT 1")) {
                    return rs.next();
                }
            });
        } catch (RuntimeException e) {
            log.warn("SQLite health check failed: {}", e.getMessage());
            return false;
        }
    }

    /** A local SQLite file has no notion of published versions; /ready then relies on health only. */
    @Override
    public long servedVersion() {
        return versionTracker.currentVersion();
    }

    @Override
    public void close() {
        List<Connection> toClose;
        synchronized (poolLock) {
            closed = true;
            poolGeneration++;
            toClose = new ArrayList<>(idle.size());
            while (!idle.isEmpty()) {
                toClose.add(idle.pollFirst().conn());
                activeCount--;
            }
            poolLock.notifyAll();
        }
        closeQuietlyAll(toClose);
    }
}
