package com.fourbytees.index.hazelcast;

import com.fourbytees.common.model.Book;
import com.fourbytees.common.model.BookMetadata;
import com.fourbytees.common.model.SearchResult;
import com.fourbytees.common.parser.BodyTokenizer;
import com.fourbytees.common.spi.IndexWriter;
import com.fourbytees.common.spi.SearchBackend;
import com.fourbytees.index.sqlite.SqliteIndexWriter;
import com.fourbytees.index.sqlite.SqliteSearchBackend;
import com.fourbytees.index.sqlite.SqliteStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Strict 1-to-1 equivalence suite comparing Design A ({@link SqliteSearchBackend}) against
 * Design B ({@link HazelcastSearchBackend}) across identical documents, updates, filters, ties, and pagination.
 */
class DesignAVsDesignBEquivalenceTest {

    private record CorpusDoc(BookMetadata meta, String body) {}

    @Test
    void designBMatchesDesignABitForBitAcrossQueriesFiltersTiesAndPagination(@TempDir Path tempDir) throws Exception {
        String sqlitePath = tempDir.resolve("design-a.db").toString();
        SqliteStore sqliteStore = new SqliteStore(sqlitePath);
        SqliteIndexWriter writerA = new SqliteIndexWriter(sqliteStore);
        SqliteSearchBackend readerA = new SqliteSearchBackend(sqlitePath, 4);

        try (HazelcastTestCluster cluster = new HazelcastTestCluster(3, 1)) {
            IndexWriter writerB = cluster.backends.get(0).writer();
            SearchBackend readerBNode1 = cluster.backends.get(0).reader();
            SearchBackend readerBNode2 = cluster.backends.get(1).reader();
            SearchBackend readerBNode3 = cluster.backends.get(2).reader();

            List<CorpusDoc> corpus = List.of(
                    new CorpusDoc(new BookMetadata(50, "Voyage Fifty", "Jules Verne", "fr", 1870),
                            "voyage voyage voyage submarine nautilus ocean"),
                    new CorpusDoc(new BookMetadata(10, "Voyage Ten", "Jules Verne", "fr", 1873),
                            "voyage voyage voyage balloon world"),
                    new CorpusDoc(new BookMetadata(30, "Voyage Thirty", "Herman Melville", "en", 1851),
                            "voyage voyage voyage whale whale whale whale ocean"),
                    new CorpusDoc(new BookMetadata(5, "Grand Odyssey", "Homer Poet", "el", 1800),
                            "voyage voyage voyage voyage voyage sea ithaca"),
                    new CorpusDoc(new BookMetadata(99, "Short Trip", "Jane Austen", "en", 1813),
                            "voyage society manners pride prejudice pride"),
                    new CorpusDoc(new BookMetadata(12, "Anonymous Chronicle", "Unknown Scribe", null, null),
                            "chronicle ancient kingdom society"),
                    new CorpusDoc(new BookMetadata(15, "Blank Lang Tome", "Miguel de Cervantes", "", 1605),
                            "windmill knight quixote voyage"),
                    new CorpusDoc(new BookMetadata(20, "Don Quijote Parte Dos", "Miguel de Cervantes Saavedra", "es", 1615),
                            "quixote knight windmill windmill society"),
                    new CorpusDoc(new BookMetadata(25, "Science of Logic", "Georg Hegel", "de", 1812),
                            "dialectic reason spirit logic"),
                    new CorpusDoc(new BookMetadata(40, "Pride Revisited", "Jane Austen", "en", 1813),
                            "pride pride manners society london"),
                    new CorpusDoc(new BookMetadata(77, "Mutable Draft", "Draft Author", "it", 1920),
                            "obsoleteword voyage voyage"),
                    new CorpusDoc(new BookMetadata(88, "Zero Year Tome", "Luis Camoes", "pt", 0),
                            "voyage ocean"),
                    new CorpusDoc(new BookMetadata(89, "Stopwords Only Book", "Dutch Author", "nl", 1750),
                            "the and or 12345 999"),
                    new CorpusDoc(new BookMetadata(91, "Germinal", "Émile O'Zola 100%_\\", "fr", 1885),
                            "voyage coal strike")
            );

            for (CorpusDoc doc : corpus) {
                Map<String, List<Integer>> postings = BodyTokenizer.tokenize(doc.body()).postings();
                writerA.saveBookIndex(doc.meta(), postings);
                writerB.saveBookIndex(doc.meta(), postings);
            }

            BookMetadata updated77 = new BookMetadata(77, "Mutable Final", "Elena Ferrante", "en", 1813);
            Map<String, List<Integer>> updatedPostings77 =
                    BodyTokenizer.tokenize("society society society society pride").postings();
            writerA.saveBookIndex(updated77, updatedPostings77);
            writerB.saveBookIndex(updated77, updatedPostings77);

            try {
                assertEquals(writerA.indexedBooksCount(), writerB.indexedBooksCount(), "indexedBooksCount");

                for (SearchBackend readerB : List.of(readerBNode1, readerBNode2, readerBNode3)) {
                    assertEquals(readerA.availableLanguages(), readerB.availableLanguages(), "availableLanguages");
                    assertEquals(readerA.availableYears(), readerB.availableYears(), "availableYears");

                    for (int id : List.of(1, 5, 10, 12, 15, 20, 25, 30, 40, 50, 77, 88, 89, 99, 9999)) {
                        assertOptionalBooksEqual(readerA.getBookById(id), readerB.getBookById(id), "bookId=" + id);
                    }

                    String[] queries = {
                            "voyage",
                            "  VOYAGE!! ",
                            "voyage whale",
                            "the voyage",
                            "and or the",
                            "xy",
                            "society",
                            "pride",
                            "whale",
                            "obsoleteword",
                            "nonexistenttermxyz",
                            ""
                    };
                    String[] authors = {null, "", "   ", "verne", "JULES", "Austen", "cervantes",
                            "émile", "ÉMILE", "O'Zola 100%_\\", "' OR 1=1 --", "Nobody"};
                    String[] languages = {null, "", "en", "EN", "fr", "es", "de", "pt"};
                    Integer[] years = {null, 0, 1813, 1870, 1615, 1750, 1920, 2099};

                    for (String q : queries) {
                        assertSearchEquivalent(readerA, readerB, q, null, null, null, 0, 20);
                        assertSearchEquivalent(readerA, readerB, q, null, null, null, 0, 2);
                        assertSearchEquivalent(readerA, readerB, q, null, null, null, 2, 2);
                        assertSearchEquivalent(readerA, readerB, q, null, null, null, 4, 3);
                        assertSearchEquivalent(readerA, readerB, q, null, null, null, 50, 10);
                        assertSearchEquivalent(readerA, readerB, q, null, null, null, 0, 0);
                    }

                    for (String author : authors) {
                        for (String lang : languages) {
                            assertSearchEquivalent(readerA, readerB, "voyage", author, lang, null, 0, 20);
                            assertSearchEquivalent(readerA, readerB, "society", author, lang, null, 0, 20);
                        }
                    }

                    for (Integer year : years) {
                        for (String lang : List.of("en", "fr", "")) {
                            assertSearchEquivalent(readerA, readerB, "pride", null, lang, year, 0, 10);
                            assertSearchEquivalent(readerA, readerB, "voyage", "verne", lang, year, 0, 10);
                            assertSearchEquivalent(readerA, readerB, "society", "austen", lang, year, 1, 1);
                        }
                    }

                    SearchResult voyage = readerB.search("voyage", null, null, null, 0, 20);
                    assertEquals(List.of(5, 10, 30, 50, 15, 88, 91, 99),
                            voyage.books().stream().map(Book::getBook_id).toList());
                }
            } finally {
                readerA.close();
            }
        }
    }

    @Test
    void hazelcastIndexConfigFromEnvFailsFastOnInvalidBackupOrMinMembers() {
        String prevBackup = System.getProperty("HZ_INDEX_BACKUP_COUNT");
        String prevMin = System.getProperty("HZ_INDEX_MIN_MEMBERS");
        try {
            System.setProperty("HZ_INDEX_BACKUP_COUNT", "0");
            assertThrows(IllegalArgumentException.class, HazelcastIndexConfig::fromEnv);

            System.setProperty("HZ_INDEX_BACKUP_COUNT", "7");
            assertThrows(IllegalArgumentException.class, HazelcastIndexConfig::fromEnv);

            System.setProperty("HZ_INDEX_BACKUP_COUNT", "1");
            System.setProperty("HZ_INDEX_MIN_MEMBERS", "0");
            assertThrows(IllegalArgumentException.class, HazelcastIndexConfig::fromEnv);
        } finally {
            restoreProp("HZ_INDEX_BACKUP_COUNT", prevBackup);
            restoreProp("HZ_INDEX_MIN_MEMBERS", prevMin);
        }
    }

    private static void restoreProp(String key, String value) {
        if (value == null) System.clearProperty(key);
        else System.setProperty(key, value);
    }

    private static void assertSearchEquivalent(SearchBackend a, SearchBackend b,
                                               String q, String author, String lang, Integer year,
                                               int offset, int limit) throws Exception {
        SearchResult resA = a.search(q, author, lang, year, offset, limit);
        SearchResult resB = b.search(q, author, lang, year, offset, limit);
        String ctx = String.format("q='%s' author='%s' lang='%s' year=%s offset=%d limit=%d",
                q, author, lang, year, offset, limit);

        assertEquals(resA.total(), resB.total(), "total mismatch for " + ctx);
        assertEquals(resA.books().size(), resB.books().size(), "page size mismatch for " + ctx);
        for (int i = 0; i < resA.books().size(); i++) {
            assertBooksEqual(resA.books().get(i), resB.books().get(i), ctx + " at index " + i);
        }
    }

    private static void assertOptionalBooksEqual(Optional<Book> a, Optional<Book> b, String context) {
        assertEquals(a.isPresent(), b.isPresent(), "presence mismatch for " + context);
        a.ifPresent(bookA -> assertBooksEqual(bookA, b.orElseThrow(), context));
    }

    private static void assertBooksEqual(Book a, Book b, String context) {
        assertEquals(a.getBook_id(), b.getBook_id(), "book_id mismatch for " + context);
        assertEquals(a.getTitle(), b.getTitle(), "title mismatch for " + context);
        assertEquals(a.getAuthor(), b.getAuthor(), "author mismatch for " + context);
        assertEquals(a.getLanguage(), b.getLanguage(), "language mismatch for " + context);
        assertEquals(a.getYear(), b.getYear(), "year mismatch for " + context);
    }
}
