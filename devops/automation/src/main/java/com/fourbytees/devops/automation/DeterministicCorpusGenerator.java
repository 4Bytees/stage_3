package com.fourbytees.devops.automation;

import com.fourbytees.common.parser.BodyTokenizer;
import com.fourbytees.devops.monitor.RunArtifacts;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

/**
 * Generates deterministic, realistic Gutenberg-compatible plain-text documents with configurable
 * length ({@code wordsPerBook}), vocabulary size ({@code vocabSize}), and seed.
 *
 * <p>Each generated book includes:</p>
 * <ul>
 *   <li>Standard Gutenberg header fields ({@code Title}, {@code Author}, {@code Language}, {@code Release Date})</li>
 *   <li>{@code *** START OF THE PROJECT GUTENBERG EBOOK ***} delimiter matching {@code GutenbergDownloader.split}</li>
 *   <li>Shared benchmark term {@code commonterm} and ground-truth ID term {@code idtermx<base26>}</li>
 *   <li>Zipf-skewed deterministic vocabulary tokens producing realistic inverted-index postings growth</li>
 * </ul>
 */
public final class DeterministicCorpusGenerator {
    public static final int DEFAULT_WORDS_PER_BOOK = 400;
    public static final int DEFAULT_VOCAB_SIZE = 2_000;
    public static final long DEFAULT_SEED = 42L;

    private static final String[] AUTHORS = {
            "Jane Austen", "Herman Melville", "Mary Shelley", "Charles Dickens",
            "Jules Verne", "Miguel de Cervantes", "Victor Hugo", "Fyodor Dostoevsky"
    };
    private static final String[] LANGUAGES = {"English", "Spanish", "French", "German"};

    private final int wordsPerBook;
    private final int vocabSize;
    private final long seed;
    private final String[] vocabulary;

    public DeterministicCorpusGenerator() {
        this(DEFAULT_WORDS_PER_BOOK, DEFAULT_VOCAB_SIZE, DEFAULT_SEED);
    }

    public DeterministicCorpusGenerator(int wordsPerBook, int vocabSize, long seed) {
        if (wordsPerBook < 10) {
            throw new IllegalArgumentException("wordsPerBook must be >= 10");
        }
        if (vocabSize < 20) {
            throw new IllegalArgumentException("vocabSize must be >= 20");
        }
        this.wordsPerBook = wordsPerBook;
        this.vocabSize = vocabSize;
        this.seed = seed;
        this.vocabulary = buildVocabulary(vocabSize);
    }

    public int wordsPerBook() { return wordsPerBook; }
    public int vocabSize() { return vocabSize; }
    public long seed() { return seed; }

    public static String uniqueTermFor(int bookId) {
        return "idtermx" + RunArtifacts.base26Slug(bookId);
    }

    public static String vocabularyTermForIndex(int index) {
        if (index < 0) {
            throw new IllegalArgumentException("Vocabulary index must be non-negative: " + index);
        }
        return "lex" + RunArtifacts.base26Slug(index + 1) + "term";
    }

    /**
     * Returns a deterministic mix of frequent, medium, and rare vocabulary terms present in the
     * Zipf-skewed synthetic corpus so search benchmarks distribute load across Hazelcast partitions
     * and avoid single-term SQLite page-cache bias.
     */
    public List<String> defaultBenchmarkQueries() {
        return defaultBenchmarkQueries(vocabSize);
    }

    public static List<String> defaultBenchmarkQueries(int vocabSize) {
        int clampedVocab = Math.max(20, vocabSize);
        Set<String> terms = new LinkedHashSet<>();
        terms.add("commonterm");
        int[] indices = new int[] {
                0,
                1,
                Math.min(clampedVocab - 1, 5),
                Math.min(clampedVocab - 1, Math.max(2, (int) Math.round(clampedVocab * 0.025))),
                Math.min(clampedVocab - 1, Math.max(3, (int) Math.round(clampedVocab * 0.05))),
                Math.min(clampedVocab - 1, Math.max(4, (int) Math.round(clampedVocab * 0.125))),
                Math.min(clampedVocab - 1, Math.max(5, (int) Math.round(clampedVocab * 0.25))),
                Math.min(clampedVocab - 1, Math.max(6, (int) Math.round(clampedVocab * 0.50))),
                Math.min(clampedVocab - 1, Math.max(7, (int) Math.round(clampedVocab * 0.75)))
        };
        for (int idx : indices) {
            terms.add(vocabularyTermForIndex(idx));
        }
        return List.copyOf(terms);
    }

    public String generateBook(int bookId) {
        if (bookId <= 0) {
            throw new IllegalArgumentException("bookId must be positive");
        }
        String slug = RunArtifacts.base26Slug(bookId);
        String author = AUTHORS[bookId % AUTHORS.length];
        String language = LANGUAGES[bookId % LANGUAGES.length];
        int year = 1800 + (bookId % 225);

        StringBuilder sb = new StringBuilder(wordsPerBook * 10 + 256);
        sb.append("Title: Deterministic Corpus Volume ").append(slug).append('\n');
        sb.append("Author: ").append(author).append('\n');
        sb.append("Language: ").append(language).append('\n');
        sb.append("Release Date: ").append(year).append('\n');
        sb.append("*** START OF THE PROJECT GUTENBERG EBOOK ***\n");
        sb.append(generateBody(bookId));
        return sb.toString();
    }

    public String generateBody(int bookId) {
        Random rng = new Random(seed ^ (bookId * 0x9E3779B97F4A7C15L));
        StringBuilder body = new StringBuilder(wordsPerBook * 10);
        int commonRepeats = (bookId % 5) + 1;
        for (int i = 0; i < commonRepeats; i++) {
            body.append("commonterm ");
        }
        body.append(uniqueTermFor(bookId)).append(' ');

        int remaining = Math.max(0, wordsPerBook - commonRepeats - 1);
        for (int i = 0; i < remaining; i++) {
            double u = rng.nextDouble();
            int idx = (int) Math.floor(u * u * vocabSize);
            if (idx >= vocabSize) idx = vocabSize - 1;
            body.append(vocabulary[idx]);
            body.append((i + 1) % 14 == 0 ? ".\n" : ' ');
        }
        body.append('\n');
        return body.toString();
    }

    /**
     * Computes the exact real unique postings count produced by {@link BodyTokenizer} for {@code bookId}.
     */
    public int realPostingsCount(int bookId) {
        return BodyTokenizer.tokenize(generateBody(bookId)).postings().size();
    }

    private static String[] buildVocabulary(int size) {
        String[] vocab = new String[size];
        for (int i = 0; i < size; i++) {
            vocab[i] = vocabularyTermForIndex(i);
        }
        return vocab;
    }
}
