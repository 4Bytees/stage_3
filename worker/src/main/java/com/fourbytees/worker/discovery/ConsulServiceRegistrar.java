package com.fourbytees.worker.discovery;

import com.fourbytees.common.http.DeadlineHttpClient;
import com.google.gson.Gson;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

public final class ConsulServiceRegistrar {
    static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(5);

    private final String baseUrl;
    private final String serviceName;
    private final String serviceId;
    private final String advertiseHost;
    private final int advertisePort;
    private final HttpClient httpClient;
    private final Duration requestTimeout;
    private final Gson gson = new Gson();

    public ConsulServiceRegistrar(String consulHost, int consulPort, String serviceName, String serviceId,
                                  String advertiseHost, int advertisePort) {
        this(consulHost, consulPort, serviceName, serviceId, advertiseHost, advertisePort,
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build(), DEFAULT_REQUEST_TIMEOUT);
    }

    ConsulServiceRegistrar(String consulHost, int consulPort, String serviceName, String serviceId,
                           String advertiseHost, int advertisePort, HttpClient httpClient) {
        this(consulHost, consulPort, serviceName, serviceId, advertiseHost, advertisePort,
                httpClient, DEFAULT_REQUEST_TIMEOUT);
    }

    ConsulServiceRegistrar(String consulHost, int consulPort, String serviceName, String serviceId,
                           String advertiseHost, int advertisePort, HttpClient httpClient, Duration requestTimeout) {
        String cleanConsulHost = requireNonBlank(consulHost, "consulHost");
        int validConsulPort = requireValidPort(consulPort, "consulPort");
        this.baseUrl = "http://" + cleanConsulHost + ":" + validConsulPort;
        this.serviceName = requireNonBlank(serviceName, "serviceName");
        this.serviceId = requireNonBlank(serviceId, "serviceId");
        this.advertiseHost = requireNonBlank(advertiseHost, "advertiseHost");
        this.advertisePort = requireValidPort(advertisePort, "advertisePort");
        this.httpClient = Objects.requireNonNull(httpClient, "Consul HttpClient must not be null");
        if (requestTimeout == null || requestTimeout.isZero() || requestTimeout.isNegative()) {
            throw new IllegalArgumentException("Consul request timeout must be positive");
        }
        this.requestTimeout = requestTimeout;
    }

    public void register() {
        Map<String, Object> check = new LinkedHashMap<>();
        check.put("HTTP", "http://" + advertiseHost + ":" + advertisePort + "/ready");
        check.put("Interval", "2s");
        check.put("Timeout", "1s");
        check.put("DeregisterCriticalServiceAfter", "5m");

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("Name", serviceName);
        payload.put("ID", serviceId);
        payload.put("Address", advertiseHost);
        payload.put("Port", advertisePort);
        payload.put("Check", check);

        send(HttpRequest.newBuilder(URI.create(baseUrl + "/v1/agent/service/register"))
                .timeout(requestTimeout)
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(gson.toJson(payload)))
                .build(), "register", false);
    }

    public void deregister() {
        String encodedId = URLEncoder.encode(serviceId, StandardCharsets.UTF_8).replace("+", "%20");
        send(HttpRequest.newBuilder(URI.create(baseUrl + "/v1/agent/service/deregister/" + encodedId))
                .timeout(requestTimeout)
                .PUT(HttpRequest.BodyPublishers.noBody())
                .build(), "deregister", true);
    }

    private void send(HttpRequest request, String operation, boolean allowNotFound) {
        try {
            HttpResponse<Void> response = DeadlineHttpClient.sendDiscarding(httpClient, request, requestTimeout);
            int code = response.statusCode();
            if (allowNotFound && code == 404) {
                return;
            }
            if (code < 200 || code >= 300) {
                throw new IllegalStateException("Consul " + operation + " returned HTTP " + code);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while attempting to " + operation + " service in Consul", e);
        } catch (IOException e) {
            throw new IllegalStateException("Could not " + operation + " service in Consul", e);
        }
    }

    private static String requireNonBlank(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Consul " + fieldName + " must not be null or blank");
        }
        return value.trim();
    }

    private static int requireValidPort(int port, String fieldName) {
        if (port < 1 || port > 65_535) {
            throw new IllegalArgumentException("Consul " + fieldName + " must be in 1..65535, got " + port);
        }
        return port;
    }
}
