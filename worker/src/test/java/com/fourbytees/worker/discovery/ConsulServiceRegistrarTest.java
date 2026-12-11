package com.fourbytees.worker.discovery;

import com.google.gson.Gson;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ConsulServiceRegistrarTest {
    private record Request(String method, String path, String body) {}

    @Test
    @SuppressWarnings("unchecked")
    void registersAndDeregistersServiceUsingConsulAgentApi() throws Exception {
        List<Request> requests = new ArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            requests.add(new Request(exchange.getRequestMethod(), exchange.getRequestURI().getRawPath(), body));
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        try {
            ConsulServiceRegistrar registrar = new ConsulServiceRegistrar("127.0.0.1",
                    server.getAddress().getPort(), "search-worker", "worker-node1-a", "10.0.0.7", 7000);
            registrar.register();
            registrar.deregister();

            assertEquals(2, requests.size());
            Request registration = requests.get(0);
            assertEquals("PUT", registration.method());
            assertEquals("/v1/agent/service/register", registration.path());

            Map<String, Object> payload = new Gson().fromJson(registration.body(), Map.class);
            assertEquals("search-worker", payload.get("Name"));
            assertEquals("worker-node1-a", payload.get("ID"));
            assertEquals("10.0.0.7", payload.get("Address"));
            assertEquals(7000.0, payload.get("Port"));
            Map<String, Object> check = (Map<String, Object>) payload.get("Check");
            assertEquals("http://10.0.0.7:7000/ready", check.get("HTTP"));
            assertEquals("2s", check.get("Interval"));
            assertEquals("1s", check.get("Timeout"));
            assertEquals("5m", check.get("DeregisterCriticalServiceAfter"));

            Request deregistration = requests.get(1);
            assertEquals("PUT", deregistration.method());
            assertEquals("/v1/agent/service/deregister/worker-node1-a", deregistration.path());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void deregisterTreats404AsIdempotentWhile500AndRegister404StillFail() throws Exception {
        // Arrange
        AtomicInteger statusToReturn = new AtomicInteger(404);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(statusToReturn.get(), -1);
            exchange.close();
        });
        server.start();
        try {
            ConsulServiceRegistrar registrar = new ConsulServiceRegistrar("127.0.0.1",
                    server.getAddress().getPort(), "search-worker", "worker-node1-a", "10.0.0.7", 7000);

            // Act & Assert
            assertDoesNotThrow(registrar::deregister, "404 on deregister means service is already absent");
            assertThrows(IllegalStateException.class, registrar::register, "404 on register must still fail");

            statusToReturn.set(500);
            assertThrows(IllegalStateException.class, registrar::deregister, "5xx on deregister must still fail");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void constructorValidatesHostsAndPortRangesFailFast() {
        // Arrange & Act & Assert
        assertThrows(IllegalArgumentException.class,
                () -> new ConsulServiceRegistrar(" ", 8500, "search-worker", "id-1", "10.0.0.1", 7000));
        assertThrows(IllegalArgumentException.class,
                () -> new ConsulServiceRegistrar("127.0.0.1", 0, "search-worker", "id-1", "10.0.0.1", 7000));
        assertThrows(IllegalArgumentException.class,
                () -> new ConsulServiceRegistrar("127.0.0.1", 8500, "search-worker", "id-1", "10.0.0.1", 70_000));
        assertThrows(IllegalArgumentException.class,
                () -> new ConsulServiceRegistrar("127.0.0.1", 8500, " ", "id-1", "10.0.0.1", 7000));
    }
}
