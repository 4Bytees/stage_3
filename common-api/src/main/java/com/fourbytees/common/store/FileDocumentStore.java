package com.fourbytees.common.store;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.DocumentRecord;
import com.fourbytees.common.spi.DocumentStore;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

public class FileDocumentStore implements DocumentStore {
    private final Path baseDir;

    public FileDocumentStore(Path baseDir) {
        this.baseDir = baseDir;
    }

    @Override
    public synchronized boolean saveIfAbsent(int bookId, String header, String body, String storedBy) throws IOException {
        validateBookId(bookId);
        if (exists(bookId)) {
            return false;
        }
        LocalDateTime now = LocalDateTime.now();
        Path dir = baseDir.resolve(now.format(DateTimeFormatter.ofPattern("yyyyMMdd")))
                .resolve(now.format(DateTimeFormatter.ofPattern("HH")));
        Files.createDirectories(dir);

        Path headerFile = dir.resolve(bookId + ".header.txt");
        Path bodyFile = dir.resolve(bookId + ".body.txt");
        Path tempFile = dir.resolve(bookId + ".tmp");
        Path doneFile = dir.resolve(bookId + ".done");

        Files.writeString(headerFile, header, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        Files.writeString(tempFile, body, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        try {
            Files.move(tempFile, bodyFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException atomicUnsupported) {
            Files.move(tempFile, bodyFile, StandardCopyOption.REPLACE_EXISTING);
        }
        Files.writeString(doneFile, "READY", StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        return true;
    }

    @Override
    public boolean exists(int bookId) {
        validateBookId(bookId);
        return findDirectory(bookId) != null;
    }

    @Override
    public Optional<DocumentRecord> get(int bookId) {
        validateBookId(bookId);
        Path dir = findDirectory(bookId);
        if (dir == null) {
            return Optional.empty();
        }
        try {
            String header = Files.readString(dir.resolve(bookId + ".header.txt"));
            String body = Files.readString(dir.resolve(bookId + ".body.txt"));
            long stored = Files.getLastModifiedTime(dir.resolve(bookId + ".done")).toMillis();
            return Optional.of(new DocumentRecord(bookId, header, body, stored, "file",
                    Files.exists(dir.resolve(bookId + ".published"))));
        } catch (IOException e) {
            throw new StorageException("Failed to read document " + bookId + " from " + dir, e);
        }
    }

    @Override
    public List<Integer> listIds() {
        List<Integer> ids = new ArrayList<>();
        if (!Files.exists(baseDir)) {
            return ids;
        }
        try (Stream<Path> stream = Files.walk(baseDir, 4)) {
            stream.map(p -> p.getFileName().toString())
                    .filter(name -> name.endsWith(".done"))
                    .forEach(name -> {
                        String raw = name.substring(0, name.length() - ".done".length());
                        try {
                            int id = Integer.parseInt(raw);
                            if (id > 0) ids.add(id);
                        } catch (NumberFormatException ignored) {
                        }
                    });
        } catch (IOException e) {
            throw new StorageException("Failed to list documents under " + baseDir, e);
        }
        Collections.sort(ids);
        return ids;
    }

    @Override
    public boolean isPublished(int bookId) {
        validateBookId(bookId);
        Path dir = findDirectory(bookId);
        return dir != null && Files.exists(dir.resolve(bookId + ".published"));
    }

    @Override
    public void markPublished(int bookId) {
        validateBookId(bookId);
        Path dir = findDirectory(bookId);
        if (dir == null) {
            return;
        }
        try {
            Files.writeString(dir.resolve(bookId + ".published"), "PUBLISHED",
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (IOException e) {
            throw new StorageException("Failed to mark document " + bookId + " as published", e);
        }
    }

    @Override
    public List<Integer> listUnpublishedIds() {
        List<Integer> ids = new ArrayList<>();
        for (int id : listIds()) {
            if (!isPublished(id)) {
                ids.add(id);
            }
        }
        return ids;
    }

    @Override
    public String describe() {
        return "file:" + baseDir + " (single host / shared mount only, no replication)";
    }

    private static void validateBookId(int bookId) {
        if (bookId <= 0) {
            throw new IllegalArgumentException("bookId must be positive, got: " + bookId);
        }
    }

    private Path findDirectory(int bookId) {
        if (!Files.exists(baseDir)) {
            return null;
        }
        if (!Files.isDirectory(baseDir)) {
            throw new StorageException("Document store base path is not a directory: " + baseDir);
        }
        try (Stream<Path> stream = Files.walk(baseDir, 4)) {
            return stream.filter(Files::isDirectory)
                    .filter(dir -> Files.exists(dir.resolve(bookId + ".done")))
                    .findFirst()
                    .orElse(null);
        } catch (IOException e) {
            throw new StorageException("Failed to scan document store at " + baseDir + " for book " + bookId, e);
        }
    }
}
