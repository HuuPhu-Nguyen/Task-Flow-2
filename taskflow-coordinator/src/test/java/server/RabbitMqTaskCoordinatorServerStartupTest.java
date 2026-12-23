package server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import server.db.DatabaseManager;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RabbitMqTaskCoordinatorServerStartupTest {
    @TempDir
    Path tempDir;

    @Test
    void databaseFactoryFailureAbortsDurableStartup() {
        SQLException failure = new SQLException("injected open failure");
        AtomicBoolean recoveryCalled = new AtomicBoolean();

        IllegalStateException thrown = assertThrows(
                IllegalStateException.class,
                () -> RabbitMqTaskCoordinatorServer.openRecoveredDatabase(
                        () -> {
                            throw failure;
                        },
                        database -> {
                            recoveryCalled.set(true);
                            return recovery(true);
                        }
                )
        );

        assertSame(failure, thrown.getCause());
        assertFalse(recoveryCalled.get());
    }

    @Test
    void unsuccessfulRecoveryClosesDatabaseAndAbortsDurableStartup() throws Exception {
        try (CountingDatabaseManager database = openDatabase()) {
            assertThrows(
                    IllegalStateException.class,
                    () -> RabbitMqTaskCoordinatorServer.openRecoveredDatabase(
                            () -> database,
                            opened -> recovery(false)
                    )
            );

            assertEquals(1, database.closes());
        }
    }

    @Test
    void thrownRecoveryClosesDatabaseAndKeepsTheCause() throws Exception {
        IllegalArgumentException failure = new IllegalArgumentException("injected recovery failure");
        try (CountingDatabaseManager database = openDatabase()) {
            IllegalStateException thrown = assertThrows(
                    IllegalStateException.class,
                    () -> RabbitMqTaskCoordinatorServer.openRecoveredDatabase(
                            () -> database,
                            opened -> {
                                throw failure;
                            }
                    )
            );

            assertSame(failure, thrown.getCause());
            assertEquals(1, database.closes());
        }
    }

    @Test
    void successfulRecoveryReturnsTheOpenDatabase() throws Exception {
        CoordinatorStartupRecovery.RecoveryResult recovery = recovery(true);
        try (CountingDatabaseManager database = openDatabase()) {
            RabbitMqTaskCoordinatorServer.RecoveredDatabase recovered =
                    RabbitMqTaskCoordinatorServer.openRecoveredDatabase(
                            () -> database,
                            opened -> recovery
                    );

            assertSame(database, recovered.database());
            assertSame(recovery, recovered.recovery());
            assertEquals(0, database.closes());
        }
    }

    @Test
    void startupAbortRunsExistingShutdownActionExactlyOnce() {
        AtomicInteger shutdowns = new AtomicInteger();
        IOException cause = new IOException(null, new IllegalStateException("injected startup failure"));

        IllegalStateException aborted = RabbitMqTaskCoordinatorServer.abortStartup(
                shutdowns::incrementAndGet,
                cause
        );

        assertEquals(1, shutdowns.get());
        assertSame(cause, aborted.getCause());
        assertTrue(aborted.getMessage().contains("injected startup failure"));
    }

    @Test
    void startupAbortKeepsTheCauseWhenShutdownAlsoFails() {
        IllegalStateException cause = new IllegalStateException("injected startup failure");
        IllegalStateException shutdownFailure = new IllegalStateException("injected shutdown failure");

        IllegalStateException aborted = RabbitMqTaskCoordinatorServer.abortStartup(
                () -> {
                    throw shutdownFailure;
                },
                cause
        );

        assertSame(cause, aborted.getCause());
        assertEquals(List.of(shutdownFailure), List.of(aborted.getSuppressed()));
    }

    private CountingDatabaseManager openDatabase() throws SQLException {
        return new CountingDatabaseManager(tempDir.resolve("coordinator-startup.db"));
    }

    private static CoordinatorStartupRecovery.RecoveryResult recovery(boolean successful) {
        return new CoordinatorStartupRecovery.RecoveryResult(
                successful,
                List.of(),
                Map.of(),
                Map.of(),
                0
        );
    }

    private static final class CountingDatabaseManager extends DatabaseManager {
        private int closes;

        private CountingDatabaseManager(Path path) throws SQLException {
            super(path.toString());
        }

        @Override
        public void close() {
            closes++;
            super.close();
        }

        private int closes() {
            return closes;
        }
    }
}
