package transport.rabbitmq;

import protocol.NumericSettings;
import protocol.PayloadLimits;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public record RabbitMqTransportConfig(
        String host,
        int port,
        String username,
        String password,
        String virtualHost,
        String exchangeName,
        String queuePrefix,
        boolean durable,
        int prefetchCount,
        long publisherConfirmTimeoutMillis,
        boolean deadLetterEnabled,
        String deadLetterExchangeName,
        String deadLetterQueueName,
        String deadLetterRoutingKey,
        List<Long> retryDelaysMillis
) {
    public static final int DEFAULT_PORT = 5672;
    public static final List<Long> DEFAULT_RETRY_DELAYS_MILLIS = List.of(1000L, 5000L, 30000L);
    private static final int OTHER_MESSAGE_FIELDS_BYTES = 1024 * 1024;

    public RabbitMqTransportConfig {
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("host is required");
        }
        if (port <= 0) {
            throw new IllegalArgumentException("port must be positive");
        }
        if (username == null || username.isBlank()) {
            throw new IllegalArgumentException("username is required");
        }
        if (password == null) {
            throw new IllegalArgumentException("password is required");
        }
        if (virtualHost == null || virtualHost.isBlank()) {
            throw new IllegalArgumentException("virtualHost is required");
        }
        if (exchangeName == null || exchangeName.isBlank()) {
            throw new IllegalArgumentException("exchangeName is required");
        }
        if (queuePrefix == null || queuePrefix.isBlank()) {
            throw new IllegalArgumentException("queuePrefix is required");
        }
        if (prefetchCount <= 0) {
            throw new IllegalArgumentException("prefetchCount must be positive");
        }
        if (publisherConfirmTimeoutMillis <= 0) {
            throw new IllegalArgumentException("publisherConfirmTimeoutMillis must be positive");
        }
        if (deadLetterEnabled) {
            if (deadLetterExchangeName == null || deadLetterExchangeName.isBlank()) {
                throw new IllegalArgumentException("deadLetterExchangeName is required when dead lettering is enabled");
            }
            if (deadLetterQueueName == null || deadLetterQueueName.isBlank()) {
                throw new IllegalArgumentException("deadLetterQueueName is required when dead lettering is enabled");
            }
            if (deadLetterRoutingKey == null || deadLetterRoutingKey.isBlank()) {
                throw new IllegalArgumentException("deadLetterRoutingKey is required when dead lettering is enabled");
            }
        }
        if (retryDelaysMillis == null || retryDelaysMillis.isEmpty()) {
            throw new IllegalArgumentException("retryDelaysMillis must contain at least one delay");
        }
        for (Long retryDelayMillis : retryDelaysMillis) {
            if (retryDelayMillis == null || retryDelayMillis <= 0) {
                throw new IllegalArgumentException("retryDelaysMillis values must be positive");
            }
        }
        retryDelaysMillis = List.copyOf(retryDelaysMillis);
    }

    public RabbitMqTransportConfig(
            String host,
            int port,
            String username,
            String password,
            String virtualHost,
            String exchangeName,
            String queuePrefix,
            boolean durable,
            int prefetchCount,
            long publisherConfirmTimeoutMillis,
            boolean deadLetterEnabled,
            String deadLetterExchangeName,
            String deadLetterQueueName,
            String deadLetterRoutingKey
    ) {
        this(
                host,
                port,
                username,
                password,
                virtualHost,
                exchangeName,
                queuePrefix,
                durable,
                prefetchCount,
                publisherConfirmTimeoutMillis,
                deadLetterEnabled,
                deadLetterExchangeName,
                deadLetterQueueName,
                deadLetterRoutingKey,
                DEFAULT_RETRY_DELAYS_MILLIS
        );
    }

    public static RabbitMqTransportConfig localDefaults() {
        return new RabbitMqTransportConfig(
                "localhost",
                DEFAULT_PORT,
                "guest",
                "guest",
                "/",
                "taskflow.exchange",
                "taskflow",
                true,
                3,
                5000L,
                true,
                "taskflow.dead-letter.exchange",
                "taskflow.dead-letter",
                "dead-letter",
                DEFAULT_RETRY_DELAYS_MILLIS
        );
    }

    /**
     * The size up to which a connection accepts a message. The RabbitMQ client closes
     * the connection of a receiver above it, so it covers every payload that
     * {@link PayloadLimits} allows, plus the other fields of the message.
     */
    static int maxInboundMessageBytes() {
        long payloadBytes = Math.max(PayloadLimits.maxJobPayloadBytes(), PayloadLimits.maxResultBytes());
        return (int) Math.min(payloadBytes, Integer.MAX_VALUE - OTHER_MESSAGE_FIELDS_BYTES)
                + OTHER_MESSAGE_FIELDS_BYTES;
    }

    public static RabbitMqTransportConfig fromEnvironment() {
        return fromEnvironment(System.getenv());
    }

    public static RabbitMqTransportConfig fromEnvironment(Map<String, String> env) {
        RabbitMqTransportConfig defaults = localDefaults();
        return new RabbitMqTransportConfig(
                value(env, "TASKFLOW_RABBITMQ_HOST", defaults.host()),
                intValue(env, "TASKFLOW_RABBITMQ_PORT", defaults.port()),
                value(env, "TASKFLOW_RABBITMQ_USERNAME", defaults.username()),
                value(env, "TASKFLOW_RABBITMQ_PASSWORD", defaults.password()),
                value(env, "TASKFLOW_RABBITMQ_VHOST", defaults.virtualHost()),
                value(env, "TASKFLOW_RABBITMQ_EXCHANGE", defaults.exchangeName()),
                value(env, "TASKFLOW_RABBITMQ_QUEUE_PREFIX", defaults.queuePrefix()),
                booleanValue(env, "TASKFLOW_RABBITMQ_DURABLE", defaults.durable()),
                intValue(env, "TASKFLOW_RABBITMQ_PREFETCH", defaults.prefetchCount()),
                longValue(env, "TASKFLOW_RABBITMQ_PUBLISH_CONFIRM_TIMEOUT_MS", defaults.publisherConfirmTimeoutMillis()),
                booleanValue(env, "TASKFLOW_RABBITMQ_DEAD_LETTER_ENABLED", defaults.deadLetterEnabled()),
                value(env, "TASKFLOW_RABBITMQ_DEAD_LETTER_EXCHANGE", defaults.deadLetterExchangeName()),
                value(env, "TASKFLOW_RABBITMQ_DEAD_LETTER_QUEUE", defaults.deadLetterQueueName()),
                value(env, "TASKFLOW_RABBITMQ_DEAD_LETTER_ROUTING_KEY", defaults.deadLetterRoutingKey()),
                retryDelays(
                        env,
                        "TASKFLOW_RABBITMQ_RETRY_DELAYS_MS",
                        defaults.retryDelaysMillis()
                )
        );
    }

    /**
     * Returns this configuration with room for at least {@code messages}
     * unacknowledged messages per consumer.
     */
    public RabbitMqTransportConfig withPrefetchAtLeast(int messages) {
        if (messages <= prefetchCount) {
            return this;
        }
        return new RabbitMqTransportConfig(
                host,
                port,
                username,
                password,
                virtualHost,
                exchangeName,
                queuePrefix,
                durable,
                messages,
                publisherConfirmTimeoutMillis,
                deadLetterEnabled,
                deadLetterExchangeName,
                deadLetterQueueName,
                deadLetterRoutingKey,
                retryDelaysMillis
        );
    }

    public int maxDeliveryAttempts() {
        return retryDelaysMillis.size() + 1;
    }

    private static String value(Map<String, String> env, String key, String fallback) {
        String value = env.get(key);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static int intValue(Map<String, String> env, String key, int fallback) {
        String value = env.get(key);
        return value == null || value.isBlank() ? fallback : NumericSettings.parseInt(key, value);
    }

    private static long longValue(Map<String, String> env, String key, long fallback) {
        String value = env.get(key);
        return value == null || value.isBlank() ? fallback : NumericSettings.parseLong(key, value);
    }

    private static List<Long> retryDelays(Map<String, String> env,
                                          String key,
                                          List<Long> fallback) {
        String value = env.get(key);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        List<Long> delays = new ArrayList<>();
        for (String rawDelay : value.split(",", -1)) {
            String delay = rawDelay.trim();
            if (delay.isEmpty()) {
                throw new IllegalArgumentException(key + " must be a comma-separated list of positive integers");
            }
            try {
                delays.add(Long.parseLong(delay));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(
                        key + " must be a comma-separated list of positive integers",
                        e
                );
            }
        }
        return delays;
    }

    private static boolean booleanValue(Map<String, String> env, String key, boolean fallback) {
        String value = env.get(key);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        if ("true".equalsIgnoreCase(value)) {
            return true;
        }
        if ("false".equalsIgnoreCase(value)) {
            return false;
        }
        throw new IllegalArgumentException(key + " must be true or false");
    }
}
