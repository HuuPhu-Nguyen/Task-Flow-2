package transport.rabbitmq;

import org.junit.jupiter.api.Test;
import protocol.PayloadLimits;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RabbitMqTransportConfigTest {
    @Test
    void usesLocalDefaultsWhenEnvironmentIsEmpty() {
        RabbitMqTransportConfig config = RabbitMqTransportConfig.fromEnvironment(Map.of());

        assertEquals("localhost", config.host());
        assertEquals(5672, config.port());
        assertEquals("guest", config.username());
        assertEquals("/", config.virtualHost());
        assertEquals("taskflow.exchange", config.exchangeName());
        assertEquals("taskflow", config.queuePrefix());
        assertEquals(3, config.prefetchCount());
        assertEquals(5000L, config.publisherConfirmTimeoutMillis());
        assertTrue(config.deadLetterEnabled());
        assertEquals("taskflow.dead-letter.exchange", config.deadLetterExchangeName());
        assertEquals("taskflow.dead-letter", config.deadLetterQueueName());
        assertEquals("dead-letter", config.deadLetterRoutingKey());
        assertEquals(List.of(1000L, 5000L, 30000L), config.retryDelaysMillis());
        assertEquals(4, config.maxDeliveryAttempts());
    }

    @Test
    void connectionAcceptsEveryPayloadThatTheLimitsAllow() {
        int otherFieldsBytes = 1024 * 1024;
        assertEquals(64 * 1024 * 1024 + otherFieldsBytes, RabbitMqTransportConfig.maxInboundMessageBytes());

        for (String property : List.of(
                PayloadLimits.MAX_RESULT_BYTES_PROPERTY,
                PayloadLimits.MAX_JOB_PAYLOAD_BYTES_PROPERTY
        )) {
            try {
                System.setProperty(property, "100000000");
                assertEquals(100_000_000 + otherFieldsBytes, RabbitMqTransportConfig.maxInboundMessageBytes());
                System.setProperty(property, String.valueOf(Long.MAX_VALUE));
                assertEquals(Integer.MAX_VALUE, RabbitMqTransportConfig.maxInboundMessageBytes());
            } finally {
                System.clearProperty(property);
            }
        }
    }

    @Test
    void readsEnvironmentOverrides() {
        RabbitMqTransportConfig config = RabbitMqTransportConfig.fromEnvironment(Map.ofEntries(
                Map.entry("TASKFLOW_RABBITMQ_HOST", "broker"),
                Map.entry("TASKFLOW_RABBITMQ_PORT", "5673"),
                Map.entry("TASKFLOW_RABBITMQ_USERNAME", "taskflow"),
                Map.entry("TASKFLOW_RABBITMQ_PASSWORD", "secret"),
                Map.entry("TASKFLOW_RABBITMQ_VHOST", "/taskflow"),
                Map.entry("TASKFLOW_RABBITMQ_EXCHANGE", "tf.exchange"),
                Map.entry("TASKFLOW_RABBITMQ_QUEUE_PREFIX", "tf"),
                Map.entry("TASKFLOW_RABBITMQ_DURABLE", "false"),
                Map.entry("TASKFLOW_RABBITMQ_PREFETCH", "9"),
                Map.entry("TASKFLOW_RABBITMQ_PUBLISH_CONFIRM_TIMEOUT_MS", "2000"),
                Map.entry("TASKFLOW_RABBITMQ_DEAD_LETTER_ENABLED", "true"),
                Map.entry("TASKFLOW_RABBITMQ_DEAD_LETTER_EXCHANGE", "tf.dlx"),
                Map.entry("TASKFLOW_RABBITMQ_DEAD_LETTER_QUEUE", "tf.dlq"),
                Map.entry("TASKFLOW_RABBITMQ_DEAD_LETTER_ROUTING_KEY", "tf.dead"),
                Map.entry("TASKFLOW_RABBITMQ_RETRY_DELAYS_MS", "25, 100,250")
        ));

        assertEquals("broker", config.host());
        assertEquals(5673, config.port());
        assertEquals("taskflow", config.username());
        assertEquals("secret", config.password());
        assertEquals("/taskflow", config.virtualHost());
        assertEquals("tf.exchange", config.exchangeName());
        assertEquals("tf", config.queuePrefix());
        assertEquals(false, config.durable());
        assertEquals(9, config.prefetchCount());
        assertEquals(2000L, config.publisherConfirmTimeoutMillis());
        assertEquals(true, config.deadLetterEnabled());
        assertEquals("tf.dlx", config.deadLetterExchangeName());
        assertEquals("tf.dlq", config.deadLetterQueueName());
        assertEquals("tf.dead", config.deadLetterRoutingKey());
        assertEquals(List.of(25L, 100L, 250L), config.retryDelaysMillis());
        assertEquals(4, config.maxDeliveryAttempts());
    }

    @Test
    void prefetchCanBeRaisedButNotLowered() {
        RabbitMqTransportConfig defaults = RabbitMqTransportConfig.localDefaults();

        assertSame(defaults, defaults.withPrefetchAtLeast(defaults.prefetchCount()));
        assertSame(defaults, defaults.withPrefetchAtLeast(0));
        assertEquals(
                new RabbitMqTransportConfig(
                        defaults.host(),
                        defaults.port(),
                        defaults.username(),
                        defaults.password(),
                        defaults.virtualHost(),
                        defaults.exchangeName(),
                        defaults.queuePrefix(),
                        defaults.durable(),
                        16,
                        defaults.publisherConfirmTimeoutMillis(),
                        defaults.deadLetterEnabled(),
                        defaults.deadLetterExchangeName(),
                        defaults.deadLetterQueueName(),
                        defaults.deadLetterRoutingKey(),
                        defaults.retryDelaysMillis()
                ),
                defaults.withPrefetchAtLeast(16)
        );
    }

    @Test
    void rejectsMissingDeadLetterNamesWhenDeadLetteringIsEnabled() {
        RabbitMqTransportConfig defaults = RabbitMqTransportConfig.localDefaults();

        assertThrows(IllegalArgumentException.class, () -> new RabbitMqTransportConfig(
                defaults.host(),
                defaults.port(),
                defaults.username(),
                defaults.password(),
                defaults.virtualHost(),
                defaults.exchangeName(),
                defaults.queuePrefix(),
                defaults.durable(),
                defaults.prefetchCount(),
                defaults.publisherConfirmTimeoutMillis(),
                true,
                "",
                defaults.deadLetterQueueName(),
                defaults.deadLetterRoutingKey()
        ));
    }

    @Test
    void rejectsInvalidBooleanEnvironmentValues() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> RabbitMqTransportConfig.fromEnvironment(Map.of(
                        "TASKFLOW_RABBITMQ_DURABLE", "maybe"
                )));

        assertEquals("TASKFLOW_RABBITMQ_DURABLE must be true or false", error.getMessage());
    }

    @Test
    void rejectsNonPositivePublisherConfirmTimeout() {
        RabbitMqTransportConfig defaults = RabbitMqTransportConfig.localDefaults();

        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> new RabbitMqTransportConfig(
                defaults.host(),
                defaults.port(),
                defaults.username(),
                defaults.password(),
                defaults.virtualHost(),
                defaults.exchangeName(),
                defaults.queuePrefix(),
                defaults.durable(),
                defaults.prefetchCount(),
                0L,
                defaults.deadLetterEnabled(),
                defaults.deadLetterExchangeName(),
                defaults.deadLetterQueueName(),
                defaults.deadLetterRoutingKey()
        ));

        assertEquals("publisherConfirmTimeoutMillis must be positive", error.getMessage());
    }

    @Test
    void rejectsMissingOrNonPositiveRetryDelays() {
        RabbitMqTransportConfig defaults = RabbitMqTransportConfig.localDefaults();

        IllegalArgumentException empty = assertThrows(
                IllegalArgumentException.class,
                () -> configWithRetryDelays(defaults, List.of())
        );
        assertEquals("retryDelaysMillis must contain at least one delay", empty.getMessage());

        IllegalArgumentException nonPositive = assertThrows(
                IllegalArgumentException.class,
                () -> configWithRetryDelays(defaults, List.of(100L, 0L))
        );
        assertEquals("retryDelaysMillis values must be positive", nonPositive.getMessage());
    }

    @Test
    void rejectsMalformedRetryDelayEnvironmentValue() {
        IllegalArgumentException error = assertThrows(
                IllegalArgumentException.class,
                () -> RabbitMqTransportConfig.fromEnvironment(Map.of(
                        "TASKFLOW_RABBITMQ_RETRY_DELAYS_MS",
                        "100,,300"
                ))
        );

        assertEquals(
                "TASKFLOW_RABBITMQ_RETRY_DELAYS_MS must be a comma-separated list of positive integers",
                error.getMessage()
        );
    }

    private static RabbitMqTransportConfig configWithRetryDelays(
            RabbitMqTransportConfig defaults,
            List<Long> retryDelaysMillis
    ) {
        return new RabbitMqTransportConfig(
                defaults.host(),
                defaults.port(),
                defaults.username(),
                defaults.password(),
                defaults.virtualHost(),
                defaults.exchangeName(),
                defaults.queuePrefix(),
                defaults.durable(),
                defaults.prefetchCount(),
                defaults.publisherConfirmTimeoutMillis(),
                defaults.deadLetterEnabled(),
                defaults.deadLetterExchangeName(),
                defaults.deadLetterQueueName(),
                defaults.deadLetterRoutingKey(),
                retryDelaysMillis
        );
    }
}
