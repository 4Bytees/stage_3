package com.fourbytees.common.spi;

import java.util.Optional;

public interface IndexBackend {
    String name();

    IndexWriter writer();

    SearchBackend reader();

    default Optional<Object> extension(Class<?> type) {
        return Optional.empty();
    }

    void close();
}
