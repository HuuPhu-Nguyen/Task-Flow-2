package server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** Runs the program itself, because the failure was a process that stayed open without work. */
class CoordinatorStartupFailureTest {
    private static final long EXIT_TIMEOUT_SECONDS = 30L;
    /** AMQP 0-9-1 {@code connection.start}, which offers a PLAIN login. */
    private static final byte[] CONNECTION_START = HexFormat.of().parseHex(
            "0100000000001c" + "000a000a0009" + "00000000"
                    + "00000005504c41494e" + "00000005656e5f5553" + "ce"
    );

    @TempDir
    Path tempDir;

    @ParameterizedTest
    @CsvSource({
            "TASKFLOW_MAX_TASK_RETRIES, abc",
            "TASKFLOW_MAX_RESULT_BYTES, 64MB",
            "TASKFLOW_RABBITMQ_PORT, 56x72"
    })
    void wrongSettingEndsTheProgramAndIsNamed(String setting, String value) throws Exception {
        String output = runUntilExit(Map.of(setting, value));

        assertTrue(output.contains(setting), output);
        assertTrue(output.contains(value), output);
    }

    @Test
    void refusedLoginEndsTheProgramAfterTheStatusPageStarted() throws Exception {
        try (ServerSocket broker = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            Thread.ofPlatform().daemon().start(() -> refuseLogin(broker));

            String output = runUntilExit(Map.of(
                    "TASKFLOW_RABBITMQ_HOST", broker.getInetAddress().getHostAddress(),
                    "TASKFLOW_RABBITMQ_PORT", String.valueOf(broker.getLocalPort())
            ));

            assertTrue(output.contains("event=coordinator_operations_endpoint_started"), output);
            assertTrue(output.contains("event=coordinator_startup_failed"), output);
        }
    }

    private static void refuseLogin(ServerSocket broker) {
        try (Socket client = broker.accept()) {
            client.getInputStream().readNBytes("AMQP0091".length());
            client.getOutputStream().write(CONNECTION_START);
            client.getInputStream().read();
        } catch (IOException ignored) {
            // The assertions report what the program did.
        }
    }

    private String runUntilExit(Map<String, String> settings) throws Exception {
        Path log = tempDir.resolve("coordinator.log");
        ProcessBuilder builder = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                TaskCoordinatorServer.class.getName()
        )
                .directory(tempDir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(log.toFile());
        builder.environment().put("TASKFLOW_METRICS_PORT", "0");
        builder.environment().putAll(settings);

        Process process = builder.start();
        if (!process.waitFor(EXIT_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            process.destroyForcibly().waitFor(EXIT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            fail("The coordinator stayed open:\n" + Files.readString(log, StandardCharsets.UTF_8));
        }
        String output = Files.readString(log, StandardCharsets.UTF_8);
        assertEquals(1, process.exitValue(), output);
        return output;
    }
}
