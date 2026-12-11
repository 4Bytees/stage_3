package com.fourbytees.index.hazelcast;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.Book;
import com.fourbytees.common.model.SearchResult;
import com.fourbytees.common.parser.BodyTokenizer;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.SearchBackend;
import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.partition.Partition;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Distributed {@link SearchBackend} for Design B reading directly from partitioned Hazelcast {@link IMap}s.
 *
 * <p>Preserves exact query normalization, filter semantics, deterministic {@code freq DESC, book_id ASC}
 * ranking, pagination, and facet ordering of {@code SqliteSearchBackend}, while recording atomic
 * local-vs-remote partition telemetry and lookup latency.</p>
 */
public final class HazelcastSearchBackend implements SearchBackend {

    private record ScoredBook(StoredBook book, int freq) {}

    private final HazelcastInstance hazelcast;
    private final Coordination coordination;
    private final HazelcastIndexStore store;
    private final HazelcastIndexDiagnostics diagnostics;
    private volatile boolean closed;

    public HazelcastSearchBackend(HazelcastInstance hazelcast, Coordination coordination,
                                  HazelcastIndexStore store, HazelcastIndexDiagnostics diagnostics) {
        this.hazelcast = hazelcast;
        this.coordination = coordination;
        this.store = store;
        this.diagnostics = diagnostics;
    }

    @Override
    public SearchResult search(String rawQuery, String authorFilter, String languageFilter,
                               Integer yearFilter, int offset, int limit) {
        if (closed || !hazelcast.getLifecycleService().isRunning()) {
            throw new StorageException("Hazelcast search backend is not active");
        }
        Optional<String> normalized = BodyTokenizer.normalizeQueryTerm(rawQuery);
        if (normalized.isEmpty()) {
            return new SearchResult(Collections.emptyList(), 0);
        }
        String term = normalized.get();

        TermPostings postings = null;
        Map<Integer, StoredBook> candidateBooks = Collections.emptyMap();
        try {
            for (int attempt = 0; attempt < 2; attempt++) {
                long gen = store.activeGeneration();
                try {
                    IMap<String, TermPostings> postingsMap = store.postingsMap(gen);

                    Partition partition = hazelcast.getPartitionService().getPartition(term);
                    Member owner = partition != null ? partition.getOwner() : null;
                    boolean localPartition = owner != null && owner.localMember();

                    long t0 = System.nanoTime();
                    postings = postingsMap.get(term);
                    long lookupLatencyNs = System.nanoTime() - t0;
                    if (attempt == 0) {
                        diagnostics.recordTermLookup(localPartition, lookupLatencyNs);
                    }

                    if (postings == null || postings.isEmpty()) {
                        if (attempt == 0 && store.activeGeneration() != gen) {
                            continue;
                        }
                        return new SearchResult(Collections.emptyList(), 0);
                    }

                    Set<Integer> candidateIds = postings.bookIds();
                    candidateBooks = store.booksMap(gen).getAll(candidateIds);
                    if (candidateBooks.size() < candidateIds.size() && attempt == 0 && store.activeGeneration() != gen) {
                        continue;
                    }
                    break;
                } catch (RuntimeException e) {
                    if (attempt == 0 && hazelcast.getLifecycleService().isRunning() && store.activeGeneration() != gen) {
                        continue;
                    }
                    throw e;
                }
            }
        } catch (StorageException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new StorageException("Hazelcast search query failed", e);
        }
        if (postings == null || postings.isEmpty() || candidateBooks.isEmpty()) {
            return new SearchResult(Collections.emptyList(), 0);
        }

        String authorNeedle = (authorFilter != null && !authorFilter.isBlank())
                ? authorFilter.trim().toLowerCase(Locale.ROOT)
                : null;
        String langExpected = (languageFilter != null && !languageFilter.isBlank())
                ? languageFilter.trim().toLowerCase(Locale.ROOT)
                : null;

        List<ScoredBook> matched = new ArrayList<>(candidateBooks.size());
        for (Map.Entry<Integer, Integer> posting : postings.entries().entrySet()) {
            int bookId = posting.getKey();
            Integer freq = posting.getValue();
            if (freq == null || freq <= 0) {
                continue;
            }
            StoredBook book = candidateBooks.get(bookId);
            if (book == null) {
                continue;
            }
            if (authorNeedle != null) {
                if (book.author() == null || !book.author().toLowerCase(Locale.ROOT).contains(authorNeedle)) {
                    continue;
                }
            }
            if (langExpected != null) {
                if (book.language() == null || !book.language().toLowerCase(Locale.ROOT).equals(langExpected)) {
                    continue;
                }
            }
            if (yearFilter != null) {
                if (book.year() == null || book.year().intValue() != yearFilter.intValue()) {
                    continue;
                }
            }
            matched.add(new ScoredBook(book, freq));
        }

        matched.sort((a, b) -> {
            int cmp = Integer.compare(b.freq(), a.freq());
            return cmp != 0 ? cmp : Integer.compare(a.book().bookId(), b.book().bookId());
        });

        int total = matched.size();
        int safeOffset = Math.max(0, offset);
        if (safeOffset >= total || limit == 0) {
            return new SearchResult(Collections.emptyList(), total);
        }
        int end = limit < 0 ? total : (int) Math.min(total, (long) safeOffset + limit);
        List<Book> page = new ArrayList<>(end - safeOffset);
        for (int i = safeOffset; i < end; i++) {
            page.add(matched.get(i).book().toBook());
        }
        return new SearchResult(page, total);
    }

    @Override
    public Optional<Book> getBookById(int bookId) {
        if (closed || !hazelcast.getLifecycleService().isRunning()) {
            throw new StorageException("Hazelcast search backend is not active");
        }
        try {
            for (int attempt = 0; attempt < 2; attempt++) {
                long gen = store.activeGeneration();
                try {
                    StoredBook stored = store.booksMap(gen).get(bookId);
                    if (stored == null && attempt == 0 && store.activeGeneration() != gen) {
                        continue;
                    }
                    return stored == null ? Optional.empty() : Optional.of(stored.toBook());
                } catch (RuntimeException e) {
                    if (attempt == 0 && hazelcast.getLifecycleService().isRunning() && store.activeGeneration() != gen) {
                        continue;
                    }
                    throw e;
                }
            }
            return Optional.empty();
        } catch (StorageException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new StorageException("Hazelcast getBookById failed", e);
        }
    }

    @Override
    public List<String> availableLanguages() {
        if (closed || !hazelcast.getLifecycleService().isRunning()) {
            throw new StorageException("Hazelcast search backend is not active");
        }
        try {
            for (int attempt = 0; attempt < 2; attempt++) {
                long gen = store.activeGeneration();
                try {
                    Set<String> keys = store.languagesMap(gen).keySet();
                    if (keys.isEmpty() && attempt == 0 && store.activeGeneration() != gen) {
                        continue;
                    }
                    List<String> out = new ArrayList<>(keys.size());
                    for (String lang : keys) {
                        if (lang != null && !lang.isEmpty()) {
                            out.add(lang);
                        }
                    }
                    Collections.sort(out);
                    return out;
                } catch (RuntimeException e) {
                    if (attempt == 0 && hazelcast.getLifecycleService().isRunning() && store.activeGeneration() != gen) {
                        continue;
                    }
                    throw e;
                }
            }
            return Collections.emptyList();
        } catch (StorageException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new StorageException("Hazelcast availableLanguages failed", e);
        }
    }

    @Override
    public List<Integer> availableYears() {
        if (closed || !hazelcast.getLifecycleService().isRunning()) {
            throw new StorageException("Hazelcast search backend is not active");
        }
        try {
            for (int attempt = 0; attempt < 2; attempt++) {
                long gen = store.activeGeneration();
                try {
                    Set<Integer> keys = store.yearsMap(gen).keySet();
                    if (keys.isEmpty() && attempt == 0 && store.activeGeneration() != gen) {
                        continue;
                    }
                    List<Integer> out = new ArrayList<>(keys.size());
                    for (Integer year : keys) {
                        if (year != null && year > 0) {
                            out.add(year);
                        }
                    }
                    Collections.sort(out);
                    return out;
                } catch (RuntimeException e) {
                    if (attempt == 0 && hazelcast.getLifecycleService().isRunning() && store.activeGeneration() != gen) {
                        continue;
                    }
                    throw e;
                }
            }
            return Collections.emptyList();
        } catch (StorageException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new StorageException("Hazelcast availableYears failed", e);
        }
    }

    @Override
    public boolean isHealthy() {
        return !closed && diagnostics.checkReadiness().ready();
    }

    @Override
    public long servedVersion() {
        if (closed || !hazelcast.getLifecycleService().isRunning()) {
            throw new StorageException("Hazelcast search backend is not active");
        }
        try {
            return coordination.indexVersion().current();
        } catch (RuntimeException e) {
            throw new StorageException("Failed to read served index version from Hazelcast", e);
        }
    }

    public HazelcastIndexDiagnostics diagnostics() {
        return diagnostics;
    }

    @Override
    public void close() {
        closed = true;
    }
}
