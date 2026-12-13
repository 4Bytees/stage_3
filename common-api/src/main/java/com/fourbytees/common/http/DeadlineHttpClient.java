package com.fourbytees.common.http;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Java 17 {@link HttpClient} helper enforcing an end-to-end deadline across response headers AND full body
 * transfer. Actively cancels overdue {@link CompletableFuture} exchanges and closes/cleans resources in
 * {@code finally}, avoiding Java 17's header-only {@code HttpRequest.timeout(...)} hang risk.
 */
public final class DeadlineHttpClient {
    private DeadlineHttpClient() {}

    public static HttpResponse<String> sendString(HttpClient client, HttpRequest request, Duration totalDeadline)
            throws IOException, InterruptedException {
        return send(client, request, HttpResponse.BodyHandlers.ofString(), totalDeadline);
    }

    public static HttpResponse<Void> sendDiscarding(HttpClient client, HttpRequest request, Duration totalDeadline)
            throws IOException, InterruptedException {
        return send(client, request, HttpResponse.BodyHandlers.discarding(), totalDeadline);
    }

    /**
     * Streams the HTTP response body to {@code destination} within {@code totalDeadline}.
     * If headers or body streaming exceed the deadline, the exchange is cancelled, the stream is closed,
     * and any partial destination file is deleted before throwing {@link HttpTimeoutException}.
     */
    public static HttpResponse<Path> sendToFile(HttpClient client, HttpRequest request, Path destination,
                                                Duration totalDeadline)
            throws IOException, InterruptedException {
        Objects.requireNonNull(destination, "destination");
        validateDeadline(totalDeadline);
        long deadlineNanos = System.nanoTime() + totalDeadline.toNanos();
        CompletableFuture<HttpResponse<InputStream>> exchange =
                client.sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());
        HttpResponse<InputStream> response = awaitExchange(exchange, totalDeadline);
        InputStream body = response.body();
        if (response.statusCode() != 200) {
            closeQuietly(body);
            return new PathResponse(response, destination);
        }

        CompletableFuture<Void> copyFuture = CompletableFuture.runAsync(() -> {
            try (InputStream in = body; OutputStream out = Files.newOutputStream(destination)) {
                byte[] buffer = new byte[16 * 1024];
                int read;
                while ((read = in.read(buffer)) != -1) {
                    if (Thread.currentThread().isInterrupted()) {
                        throw new IOException("Snapshot copy interrupted");
                    }
                    out.write(buffer, 0, read);
                }
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        });

        boolean succeeded = false;
        try {
            long remainingMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
            copyFuture.get(remainingMs, TimeUnit.MILLISECONDS);
            succeeded = true;
            return new PathResponse(response, destination);
        } catch (TimeoutException e) {
            copyFuture.cancel(true);
            closeQuietly(body);
            exchange.cancel(true);
            throw new HttpTimeoutException("HTTP response body exceeded " + totalDeadline.toMillis() + " ms");
        } catch (ExecutionException e) {
            copyFuture.cancel(true);
            closeQuietly(body);
            exchange.cancel(true);
            Throwable cause = e.getCause();
            if (cause instanceof java.io.UncheckedIOException uio && uio.getCause() != null) {
                throw uio.getCause();
            }
            if (cause instanceof IOException io) {
                throw io;
            }
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            throw new IOException("HTTP file download failed", cause);
        } catch (InterruptedException e) {
            copyFuture.cancel(true);
            closeQuietly(body);
            exchange.cancel(true);
            throw e;
        } finally {
            closeQuietly(body);
            if (!exchange.isDone()) {
                exchange.cancel(true);
            }
            if (!succeeded) {
                deleteQuietly(destination);
            }
        }
    }

    public static <T> HttpResponse<T> send(HttpClient client, HttpRequest request,
                                           HttpResponse.BodyHandler<T> bodyHandler, Duration totalDeadline)
            throws IOException, InterruptedException {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(bodyHandler, "bodyHandler");
        validateDeadline(totalDeadline);
        CompletableFuture<HttpResponse<T>> exchange = client.sendAsync(request, bodyHandler);
        return awaitExchange(exchange, totalDeadline);
    }

    private static <T> HttpResponse<T> awaitExchange(CompletableFuture<HttpResponse<T>> exchange,
                                                     Duration totalDeadline)
            throws IOException, InterruptedException {
        CompletableFuture<HttpResponse<T>> deadline = exchange.copy()
                .orTimeout(totalDeadline.toMillis(), TimeUnit.MILLISECONDS);
        try {
            return deadline.get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof TimeoutException) {
                throw new HttpTimeoutException("HTTP response body exceeded " + totalDeadline.toMillis() + " ms");
            }
            if (cause instanceof IOException ioException) {
                throw ioException;
            }
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new IOException("HTTP request failed", cause);
        } finally {
            if (!exchange.isDone()) {
                exchange.cancel(true);
            }
        }
    }

    private static void validateDeadline(Duration totalDeadline) {
        if (totalDeadline == null || totalDeadline.isZero() || totalDeadline.isNegative()) {
            throw new IllegalArgumentException("HTTP total deadline must be positive");
        }
    }

    private static void closeQuietly(InputStream in) {
        if (in != null) {
            try {
                in.close();
            } catch (IOException ignored) {
            }
        }
    }

    private static void deleteQuietly(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException ignored) {
        }
    }

    private static final class PathResponse implements HttpResponse<Path> {
        private final HttpResponse<?> delegate;
        private final Path body;

        private PathResponse(HttpResponse<?> delegate, Path body) {
            this.delegate = delegate;
            this.body = body;
        }

        @Override public int statusCode() { return delegate.statusCode(); }
        @Override public HttpRequest request() { return delegate.request(); }
        @Override public java.util.Optional<HttpResponse<Path>> previousResponse() { return java.util.Optional.empty(); }
        @Override public java.net.http.HttpHeaders headers() { return delegate.headers(); }
        @Override public Path body() { return body; }
        @Override public java.util.Optional<javax.net.ssl.SSLSession> sslSession() { return delegate.sslSession(); }
        @Override public java.net.URI uri() { return delegate.uri(); }
        @Override public HttpClient.Version version() { return delegate.version(); }
    }
}
