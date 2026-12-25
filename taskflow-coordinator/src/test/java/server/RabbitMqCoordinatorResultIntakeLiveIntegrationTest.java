package server;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import protocol.TaskResultMessage;
import server.db.DatabaseManager;
import server.model.MessageEnvelope;
import server.rabbitmq.RabbitMqSchedulerOutput;
import server.registry.InMemoryPeerRegistry;
import server.scheduler.SchedulerConfig;
import server.scheduler.SchedulerMailbox;
import server.scheduler.TaskScheduler;
import transport.OutboundTransportMessage;
import transport.TransportRoute;
import transport.rabbitmq.RabbitMqTopology;
import transport.rabbitmq.RabbitMqTransport;
import transport.rabbitmq.RabbitMqTransportConfig;

import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RabbitMqCoordinatorResultIntakeLiveIntegrationTest {
    private static final String LIVE_TEST_PROPERTY = "taskflow.rabbitmq.live";
    private static final String LIVE_TEST_ENV = "TASKFLOW_RABBITMQ_LIVE_TEST";
    private static final int RESULT_COUNT = 5;

    @TempDir
    Path tempDir;

    @Test
    void resultsWaitInRabbitMqUntilTheMailboxHasRoom() throws Exception {
        Assumptions.assumeTrue(liveTestEnabled(),
                "Set -D" + LIVE_TEST_PROPERTY + "=true or " + LIVE_TEST_ENV + "=true to run live RabbitMQ tests.");

        RabbitMqTransportConfig config = liveConfig();
        RabbitMqTopology topology = new RabbitMqTopology(config);
        try (DatabaseManager db = new DatabaseManager(tempDir.resolve("result-intake.db").toString());
             RabbitMqTransport transport = new RabbitMqTransport(config)) {
            transport.declareTopology();
            for (int index = 1; index <= RESULT_COUNT; index++) {
                assertTrue(transport.publish(new OutboundTransportMessage(
                        TransportRoute.TASK_RESULT,
                        "peer-live",
                        taskResult(index)
                )));
            }

            // The scheduler thread is not started, so this test decides when the mailbox has room.
            BlockingQueue<MessageEnvelope> mailbox = SchedulerMailbox.create(SchedulerConfig.defaults());
            TaskScheduler scheduler = new TaskScheduler(
                    mailbox,
                    new InMemoryPeerRegistry(),
                    db,
                    new RabbitMqSchedulerOutput(transport),
                    SchedulerConfig.defaults()
            );
            RabbitMqTaskCoordinatorServer.subscribeTaskResults(
                    transport,
                    SchedulerMailbox.brokerIngress(mailbox),
                    scheduler
            );

            for (int index = 1; index <= RESULT_COUNT; index++) {
                MessageEnvelope envelope = mailbox.poll(10, TimeUnit.SECONDS);
                assertNotNull(envelope, "Result " + index + " did not arrive.");
                TaskResultMessage result = assertInstanceOf(TaskResultMessage.class, envelope.message());
                assertEquals("task-" + index, result.getTaskId());
                assertEquals(
                        RESULT_COUNT - index,
                        waitingMessages(config, topology.queueName(TransportRoute.TASK_RESULT)),
                        "The remaining results must wait in RabbitMQ."
                );
                envelope.acknowledgement().ack();
            }
        } finally {
            cleanup(config, topology);
        }
    }

    private static TaskResultMessage taskResult(int index) {
        return new TaskResultMessage(
                "peer-live",
                Instant.now().toString(),
                "task-" + index,
                "job-live",
                1,
                UUID.randomUUID().toString(),
                "result-" + index,
                true,
                ""
        );
    }

    /** Keeps the default prefetch of 3, which is larger than the mailbox's room for results. */
    private static RabbitMqTransportConfig liveConfig() {
        RabbitMqTransportConfig base = RabbitMqTransportConfig.fromEnvironment();
        String name = "taskflow.live.result-intake." + UUID.randomUUID();
        return new RabbitMqTransportConfig(
                base.host(),
                base.port(),
                base.username(),
                base.password(),
                base.virtualHost(),
                name + ".exchange",
                name,
                false,
                RabbitMqTransportConfig.localDefaults().prefetchCount(),
                base.publisherConfirmTimeoutMillis(),
                true,
                name + ".dlx",
                name + ".dlq",
                "dead-letter",
                base.retryDelaysMillis()
        );
    }

    private static boolean liveTestEnabled() {
        return Boolean.getBoolean(LIVE_TEST_PROPERTY)
                || "true".equalsIgnoreCase(System.getenv(LIVE_TEST_ENV));
    }

    private static int waitingMessages(RabbitMqTransportConfig config, String queueName) throws Exception {
        try (Connection connection = connect(config);
             Channel channel = connection.createChannel()) {
            return channel.queueDeclarePassive(queueName).getMessageCount();
        }
    }

    private static void cleanup(RabbitMqTransportConfig config, RabbitMqTopology topology) throws Exception {
        try (Connection connection = connect(config);
             Channel channel = connection.createChannel()) {
            for (TransportRoute route : TransportRoute.values()) {
                channel.queueDelete(topology.queueName(route));
            }
            for (int retryStage = 1; retryStage <= topology.retryStageCount(); retryStage++) {
                channel.queueDelete(topology.retryQueueName(retryStage));
                channel.exchangeDelete(topology.retryExchangeName(retryStage));
            }
            channel.queueDelete(topology.deadLetterQuarantineQueueName());
            channel.queueDelete(config.deadLetterQueueName());
            channel.exchangeDelete(topology.quarantineExchangeName());
            channel.exchangeDelete(config.deadLetterExchangeName());
            channel.exchangeDelete(config.exchangeName());
        }
    }

    private static Connection connect(RabbitMqTransportConfig config) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(config.host());
        factory.setPort(config.port());
        factory.setUsername(config.username());
        factory.setPassword(config.password());
        factory.setVirtualHost(config.virtualHost());
        return factory.newConnection("taskflow-live-result-intake-test");
    }
}
