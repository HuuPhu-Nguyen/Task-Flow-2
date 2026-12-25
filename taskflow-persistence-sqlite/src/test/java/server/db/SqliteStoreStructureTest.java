package server.db;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** The two rules that keep one shared SQLite connection safe. */
class SqliteStoreStructureTest {
    private static final Path SOURCES = Path.of("src", "main", "java", "server", "db");
    private static final Pattern ENDS_A_TRANSACTION =
            Pattern.compile("\\bconn\\.(commit|rollback|setAutoCommit|setSavepoint)\\(");

    @Test
    void everyPublicOperationTakesTheLock() {
        List<String> unlocked = Arrays.stream(DatabaseManager.class.getDeclaredMethods())
                .filter(method -> Modifier.isPublic(method.getModifiers()))
                .filter(method -> !method.isBridge() && !method.isSynthetic())
                .filter(method -> !Modifier.isSynchronized(method.getModifiers()))
                .map(Method::getName)
                .toList();

        assertEquals(List.of("close"), unlocked);
    }

    @Test
    void onlySqliteTransactionStartsAndEndsTransactions() throws IOException {
        List<String> owners;
        try (Stream<Path> files = Files.list(SOURCES)) {
            owners = files
                    .filter(file -> ENDS_A_TRANSACTION.matcher(read(file)).find())
                    .map(file -> file.getFileName().toString())
                    .toList();
        }

        assertEquals(List.of("SqliteTransaction.java"), owners);
    }

    @Test
    void tableClassesNeverDecideAboutATransaction() throws IOException {
        List<Path> tables;
        try (Stream<Path> files = Files.list(SOURCES)) {
            tables = files.filter(file -> file.getFileName().toString().endsWith("Table.java")).toList();
        }

        assertFalse(tables.isEmpty());
        for (Path table : tables) {
            assertFalse(read(table).contains("SqliteTransaction"), table + " must leave that to its caller");
        }
    }

    private static String read(Path file) {
        try {
            return Files.readString(file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
