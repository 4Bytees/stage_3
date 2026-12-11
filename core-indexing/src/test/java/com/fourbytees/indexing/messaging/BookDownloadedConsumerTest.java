package com.fourbytees.indexing.messaging;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.indexing.service.IndexingFixture;
import com.google.gson.Gson;
import org.apache.activemq.broker.BrokerService;
import org.junit.jupiter.api.Test;

import javax.jms.Connection;
import javax.jms.JMSException;
import javax.jms.MessageConsumer;
import javax.jms.MessageProducer;
import javax.jms.Queue;
import javax.jms.Session;
import java.lang.reflect.Proxy;
import java.net.ServerSocket;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BookDownloadedConsumerTest {
    @Test
    void reconnectsAndConsumesAfterBrokerRestarts() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        String brokerUrl = "tcp://127.0.0.1:" + port;
        BrokerService broker = startBroker(brokerUrl);
        IndexingFixture fixture = new IndexingFixture();
        fixture.downloaded(91, "ocean voyage");
        JmsSupplier jms = new JmsSupplier(brokerUrl, 50, 2.0, 500, -1);
        AtomicBoolean running = new AtomicBoolean(true);
        BookDownloadedHandler handler = new BookDownloadedHandler(fixture.orchestrator,
                fixture.coord.map(SystemConstants.MAP_BOOK_RETRIES), fixture.bookState, fixture.config);
        Thread consumerThread = new Thread(
                new BookDownloadedConsumer(jms, fixture.config, handler, running), "consumer-reconnect-test");
        consumerThread.start();

        try {
            jms.connection();
            broker.stop();
            broker.waitUntilStopped();
            Thread.sleep(1_200);
            broker = startBroker(brokerUrl);

            try (Connection producerConnection = new JmsSupplier(brokerUrl).connection();
                 Session session = producerConnection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                 MessageProducer producer = session.createProducer(session.createQueue(
                         SystemConstants.QUEUE_BOOKS_DOWNLOADED))) {
                producer.send(session.createTextMessage(new Gson().toJson(
                        new com.fourbytees.common.events.BookDownloaded("evt-91", 91, "document:91"))));
            }

            long deadline = System.currentTimeMillis() + 10_000;
            while (fixture.writer.writes.get() == 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }
            assertEquals(1, fixture.writer.writes.get());
        } finally {
            running.set(false);
            consumerThread.interrupt();
            consumerThread.join(2_000);
            jms.close();
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    private static BrokerService startBroker(String brokerUrl) throws Exception {
        BrokerService broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.addConnector(brokerUrl);
        broker.start();
        broker.waitUntilStarted();
        return broker;
    }

    @Test
    void reconnectDelayIncreasesAndIsBounded() {
        assertEquals(2_000L, BookDownloadedConsumer.nextReconnectDelay(1_000L));
        assertEquals(30_000L, BookDownloadedConsumer.nextReconnectDelay(20_000L));
    }

    @Test
    void closesDedicatedConnectionWhenSessionCloseThrowsRuntimeAndExitsFastOnShutdown() {
        // Arrange
        AtomicBoolean connectionClosed = new AtomicBoolean(false);
        AtomicBoolean running = new AtomicBoolean(true);
        IndexingFixture fixture = new IndexingFixture();
        BookDownloadedHandler handler = new BookDownloadedHandler(fixture.orchestrator,
                fixture.coord.map(SystemConstants.MAP_BOOK_RETRIES), fixture.bookState, fixture.config);

        MessageConsumer fakeConsumer = (MessageConsumer) Proxy.newProxyInstance(
                MessageConsumer.class.getClassLoader(),
                new Class<?>[] {MessageConsumer.class},
                (proxy, method, args) -> {
                    if ("receive".equals(method.getName())) {
                        running.set(false);
                        throw new JMSException("interrupted during shutdown");
                    }
                    return null;
                });
        Queue fakeQueue = () -> SystemConstants.QUEUE_BOOKS_DOWNLOADED;
        Session fakeSession = (Session) Proxy.newProxyInstance(
                Session.class.getClassLoader(),
                new Class<?>[] {Session.class},
                (proxy, method, args) -> {
                    if ("createQueue".equals(method.getName())) return fakeQueue;
                    if ("createConsumer".equals(method.getName())) return fakeConsumer;
                    if ("close".equals(method.getName())) throw new IllegalStateException("broken session close");
                    return null;
                });
        Connection fakeConnection = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (proxy, method, args) -> {
                    if ("createSession".equals(method.getName())) return fakeSession;
                    if ("close".equals(method.getName())) {
                        connectionClosed.set(true);
                    }
                    return null;
                });
        JmsSupplier fakeJms = new JmsSupplier("tcp://127.0.0.1:1") {
            @Override
            public Connection openDedicatedConnection() {
                return fakeConnection;
            }
        };

        BookDownloadedConsumer consumer = new BookDownloadedConsumer(fakeJms, fixture.config, handler, running);

        // Act
        long t0 = System.nanoTime();
        consumer.run();
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;

        // Assert
        assertTrue(connectionClosed.get(), "connection must be closed even if session.close() threw RuntimeException");
        assertTrue(elapsedMs < 500L, "stopped consumer must exit immediately without sleeping reconnect backoff, took " + elapsedMs + "ms");
    }
}
