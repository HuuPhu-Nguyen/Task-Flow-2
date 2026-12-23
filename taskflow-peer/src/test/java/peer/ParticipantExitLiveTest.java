package peer;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import protocol.JobResultMessage;
import protocol.JobSubmitMessage;
import transport.OutboundTransportMessage;
import transport.TransportRoute;
import transport.rabbitmq.RabbitMqTopology;
import transport.rabbitmq.RabbitMqTransport;
import transport.rabbitmq.RabbitMqTransportConfig;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** Runs the program itself, because the failure was a process that stayed open without work. */
class ParticipantExitLiveTest {
    private static final String LIVE_TEST_PROPERTY = "taskflow.rabbitmq.live";
    private static final String LIVE_TEST_ENV = "TASKFLOW_RABBITMQ_LIVE_TEST";
    private static final long EXIT_TIMEOUT_SECONDS = 30L;

    @TempDir
    Path tempDir;

    @Test
    void wrongSizeLimitEndsTheProgramAndIsNamed() throws Exception {
        String output = runUntilExit(Map.of("TASKFLOW_MAX_RESULT_BYTES", "64MB"));

        assertTrue(output.contains("TASKFLOW_MAX_RESULT_BYTES"), output);
        assertTrue(output.contains("64MB"), output);
    }

    @Test
    void failedSubmissionEndsTheProgram() throws Exception {
        assumeLiveBroker();
        Map<String, String> settings = isolatedTopology();
        try {
            String output = runUntilExit(settings, "submit", "image", "png", "missing-picture.jpg");

            // The program reads the file after it is connected and subscribed.
            assertTrue(output.contains("missing-picture.jpg"), output);
        } finally {
            deleteTopology(settings);
        }
    }

    @Test
    void failedJobEndsTheProgramWithItsReason() throws Exception {
        assumeLiveBroker();
        Map<String, String> settings = isolatedTopology();
        Path notes = Files.writeString(tempDir.resolve("notes.txt"), "some text");
        try (RabbitMqTransport coordinator = new RabbitMqTransport(transportConfig(settings))) {
            coordinator.declareTopology();
            // Stands in for the coordinator and answers the job with a failure.
            coordinator.subscribe(TransportRoute.JOB_SUBMIT, delivery -> {
                JobSubmitMessage job = (JobSubmitMessage) delivery.message();
                JobResultMessage failure = new JobResultMessage(
                        "COORDINATOR",
                        Instant.now().toString(),
                        job.getJobId(),
                        job.getTaskType(),
                        false,
                        List.of(),
                        "Task task-1 reached max retries. Last error: Could not decode data for broken.jpg"
                );
                assertTrue(coordinator.publishToPeer(
                        TransportRoute.JOB_RESULT,
                        job.getNodeId(),
                        new OutboundTransportMessage(TransportRoute.JOB_RESULT, "COORDINATOR", failure)
                ));
            });

            String output = runUntilExit(settings, "submit", "text", "csv", notes.toString());

            assertTrue(output.contains(
                    "failed: Task task-1 reached max retries. Last error: Could not decode data for broken.jpg"
            ), output);
        } finally {
            deleteTopology(settings);
        }
    }

    private static void assumeLiveBroker() {
        Assumptions.assumeTrue(
                Boolean.getBoolean(LIVE_TEST_PROPERTY) || "true".equalsIgnoreCase(System.getenv(LIVE_TEST_ENV)),
                "Set -D" + LIVE_TEST_PROPERTY + "=true or " + LIVE_TEST_ENV + "=true to run live RabbitMQ tests."
        );
    }

    private static Map<String, String> isolatedTopology() {
        String name = "taskflow.live.exit." + UUID.randomUUID();
        return Map.of(
                "TASKFLOW_RABBITMQ_EXCHANGE", name + ".exchange",
                "TASKFLOW_RABBITMQ_QUEUE_PREFIX", name,
                "TASKFLOW_RABBITMQ_DURABLE", "false",
                "TASKFLOW_RABBITMQ_DEAD_LETTER_EXCHANGE", name + ".dlx",
                "TASKFLOW_RABBITMQ_DEAD_LETTER_QUEUE", name + ".dlq"
        );
    }

    private static RabbitMqTransportConfig transportConfig(Map<String, String> settings) {
        Map<String, String> environment = new HashMap<>(System.getenv());
        environment.putAll(settings);
        return RabbitMqTransportConfig.fromEnvironment(environment);
    }

    private String runUntilExit(Map<String, String> settings, String... arguments) throws Exception {
        Path log = tempDir.resolve("participant.log");
        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                PeerNode.class.getName()
        ));
        command.addAll(List.of(arguments));
        ProcessBuilder builder = new ProcessBuilder(command)
                .directory(tempDir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(log.toFile());
        builder.environment().putAll(settings);

        Process process = builder.start();
        if (!process.waitFor(EXIT_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            process.destroyForcibly().waitFor(EXIT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            fail("The participant stayed open:\n" + Files.readString(log, StandardCharsets.UTF_8));
        }
        String output = Files.readString(log, StandardCharsets.UTF_8);
        assertEquals(1, process.exitValue(), output);
        return output;
    }

    private static void deleteTopology(Map<String, String> settings) throws Exception {
        RabbitMqTransportConfig config = transportConfig(settings);
        RabbitMqTopology topology = new RabbitMqTopology(config);
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(config.host());
        factory.setPort(config.port());
        factory.setUsername(config.username());
        factory.setPassword(config.password());
        factory.setVirtualHost(config.virtualHost());
        try (Connection connection = factory.newConnection(); Channel channel = connection.createChannel()) {
            for (String queue : topology.queueNames().values()) {
                channel.queueDelete(queue);
            }
            for (int stage = 1; stage <= topology.retryStageCount(); stage++) {
                channel.queueDelete(topology.retryQueueName(stage));
                channel.exchangeDelete(topology.retryExchangeName(stage));
            }
            channel.queueDelete(topology.deadLetterQueueName());
            channel.queueDelete(topology.deadLetterQuarantineQueueName());
            channel.exchangeDelete(topology.quarantineExchangeName());
            channel.exchangeDelete(topology.deadLetterExchangeName());
            channel.exchangeDelete(topology.exchangeName());
        }
    }
}
