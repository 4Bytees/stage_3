package com.fourbytees.indexing.messaging;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.indexing.config.IndexingConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.jms.Connection;
import javax.jms.Destination;
import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.MessageProducer;
import javax.jms.Session;
import javax.jms.TextMessage;
import java.util.concurrent.atomic.AtomicBoolean;

public class BookDownloadedConsumer implements Runnable {
    private static final Logger log = LoggerFactory.getLogger(BookDownloadedConsumer.class);
    static final long INITIAL_RECONNECT_DELAY_MS = 1_000L;
    static final long MAX_RECONNECT_DELAY_MS = 30_000L;
    static final long MIN_RECEIVE_TIMEOUT_MS = 100L;

    private final JmsSupplier jms;
    private final IndexingConfig config;
    private final BookDownloadedHandler handler;
    private final AtomicBoolean running;
    private long reconnectDelayMs = INITIAL_RECONNECT_DELAY_MS;

    public BookDownloadedConsumer(JmsSupplier jms, IndexingConfig config, BookDownloadedHandler handler,
                                  AtomicBoolean running) {
        this.jms = jms;
        this.config = config;
        this.handler = handler;
        this.running = running;
    }

    @Override
    public void run() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                consumeUntilStopped();
            } catch (JMSException | RuntimeException e) {
                if (!running.get() || Thread.currentThread().isInterrupted()) {
                    break;
                }
                log.warn("JMS consumer connection error ({}); reconnecting in {} ms.", e.toString(), reconnectDelayMs);
                sleep(reconnectDelayMs);
                reconnectDelayMs = nextReconnectDelay(reconnectDelayMs);
            }
        }
        log.info("JMS consumer thread ended");
    }

    static long nextReconnectDelay(long currentDelayMs) {
        if (currentDelayMs >= MAX_RECONNECT_DELAY_MS / 2) {
            return MAX_RECONNECT_DELAY_MS;
        }
        return currentDelayMs * 2;
    }

    void consumeUntilStopped() throws JMSException {
        Connection connection = jms.openDedicatedConnection();
        Session session = null;
        long receiveTimeoutMs = Math.max(MIN_RECEIVE_TIMEOUT_MS, config.receiveTimeoutMs);
        try {
            session = connection.createSession(false, Session.CLIENT_ACKNOWLEDGE);
            Destination queue = session.createQueue(SystemConstants.QUEUE_BOOKS_DOWNLOADED);
            try (MessageConsumer consumer = session.createConsumer(queue)) {
                log.info("JMS consumer listening on {}", SystemConstants.QUEUE_BOOKS_DOWNLOADED);
                reconnectDelayMs = INITIAL_RECONNECT_DELAY_MS;
                while (running.get() && !Thread.currentThread().isInterrupted()) {
                    Message message = consumer.receive(receiveTimeoutMs);
                    if (message instanceof TextMessage text) {
                        process(session, text);
                    } else if (message != null) {
                        // Not text: it can never be processed, so acknowledge it instead of looping.
                        log.warn("Discarding non-text message {}", message.getJMSMessageID());
                        message.acknowledge();
                    }
                }
            }
        } finally {
            closeSessionQuietly(session);
            JmsSupplier.closeQuietly(connection);
        }
    }

    private static void closeSessionQuietly(Session session) {
        if (session == null) {
            return;
        }
        try {
            session.close();
        } catch (Exception ignored) {
            // closing a broken session must never skip connection cleanup
        }
    }

    private void process(Session session, TextMessage message) throws JMSException {
        BookDownloadedHandler.Decision decision = handler.handle(message.getText());
        switch (decision.action()) {
            case ACK -> {
                message.acknowledge();
                log.info("Book {} done; JMS message acknowledged.", decision.bookId());
            }
            case RECOVER -> {
                sleep(config.retryLaterDelayMs);
                session.recover();
            }
            case DEAD_LETTER -> {
                Destination dlq = session.createQueue(SystemConstants.QUEUE_BOOKS_DLQ);
                try (MessageProducer producer = session.createProducer(dlq)) {
                    producer.send(session.createTextMessage(decision.dlqPayload()));
                }
                message.acknowledge();
            }
        }
    }

    private static void sleep(long ms) {
        if (ms <= 0) return;
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
