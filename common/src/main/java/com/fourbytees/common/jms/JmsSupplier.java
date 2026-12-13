package com.fourbytees.common.jms;

import com.fourbytees.common.config.Env;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.jms.Connection;
import javax.jms.DeliveryMode;
import javax.jms.Destination;
import javax.jms.JMSException;
import javax.jms.MessageProducer;
import javax.jms.Session;
import javax.jms.TextMessage;

public class JmsSupplier {
    private static final Logger log = LoggerFactory.getLogger(JmsSupplier.class);

    @FunctionalInterface
    public interface Sender {
        void send(String queue, String payload, boolean persistent) throws Exception;
    }

    private final String url;
    private final long redeliveryInitialDelayMs;
    private final double redeliveryBackoff;
    private final long redeliveryMaxDelayMs;
    private final int redeliveryMax;
    private final int sendTimeoutMs;
    private final int closeTimeoutMs;
    private Connection connection;

    public JmsSupplier(String url) {
        this(url,
                Env.getLong("JMS_REDELIVERY_INITIAL_DELAY_MS", 500),
                Env.getDouble("JMS_REDELIVERY_BACKOFF_MULTIPLIER", 2.0),
                Env.getLong("JMS_REDELIVERY_MAX_DELAY_MS", 10_000),
                Env.getInt("JMS_REDELIVERY_MAXIMUM_REDELIVERIES", 10));
    }

    public JmsSupplier(String url, long initialDelayMs, double backoff, long maxDelayMs, int maxRedeliveries) {
        this(url, initialDelayMs, backoff, maxDelayMs, maxRedeliveries,
                JmsClientFactory.defaultSendTimeoutMs(), JmsClientFactory.defaultCloseTimeoutMs());
    }

    public JmsSupplier(String url, long initialDelayMs, double backoff, long maxDelayMs, int maxRedeliveries,
                       int sendTimeoutMs, int closeTimeoutMs) {
        this.url = url;
        this.redeliveryInitialDelayMs = initialDelayMs;
        this.redeliveryBackoff = backoff;
        this.redeliveryMaxDelayMs = maxDelayMs;
        this.redeliveryMax = maxRedeliveries;
        this.sendTimeoutMs = sendTimeoutMs;
        this.closeTimeoutMs = closeTimeoutMs;
    }

    public String url() {
        return url;
    }

    public synchronized Connection connection() throws JMSException {
        if (connection == null) {
            log.info("Connecting to ActiveMQ at {}", url);
            connection = openDedicatedConnection();
        }
        return connection;
    }

    /**
     * Opens a dedicated JMS {@link Connection} for an individual consumer loop so that one consumer
     * resetting or reconnecting cannot tear down sibling consumers or producer sessions.
     */
    public Connection openDedicatedConnection() throws JMSException {
        return JmsClientFactory.createConnection(url, redeliveryInitialDelayMs, redeliveryBackoff,
                redeliveryMaxDelayMs, redeliveryMax, sendTimeoutMs, closeTimeoutMs);
    }

    public synchronized void reset() {
        resetIfMatches(connection);
    }

    public synchronized void resetIfMatches(Connection failedConnection) {
        if (connection != null && (failedConnection == null || connection == failedConnection)) {
            closeQuietly(connection);
            connection = null;
        }
    }

    public static void closeQuietly(Connection conn) {
        if (conn != null) {
            try {
                conn.close();
            } catch (Exception ignored) {
            }
        }
    }

    public boolean isAvailable() {
        Connection conn = null;
        try {
            conn = connection();
            return true;
        } catch (Exception e) {
            resetIfMatches(conn);
            return false;
        }
    }

    public Sender sender() {
        return (queue, payload, persistent) -> {
            Connection conn = null;
            try {
                conn = connection();
                try (Session session = conn.createSession(false, Session.AUTO_ACKNOWLEDGE)) {
                    Destination destination = session.createQueue(queue);
                    try (MessageProducer producer = session.createProducer(destination)) {
                        producer.setDeliveryMode(persistent ? DeliveryMode.PERSISTENT : DeliveryMode.NON_PERSISTENT);
                        TextMessage message = session.createTextMessage(payload);
                        producer.send(message);
                    }
                }
            } catch (JMSException e) {
                resetIfMatches(conn);
                throw e;
            }
        };
    }

    public synchronized void close() {
        reset();
    }
}
