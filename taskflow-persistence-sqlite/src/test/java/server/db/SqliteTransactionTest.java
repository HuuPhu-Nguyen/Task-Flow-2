package server.db;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqliteTransactionTest {
    private Connection conn;

    @BeforeEach
    void openDatabase() throws SQLException {
        conn = DriverManager.getConnection("jdbc:sqlite::memory:");
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE notes(text TEXT NOT NULL)");
        }
    }

    @AfterEach
    void closeDatabase() throws SQLException {
        conn.close();
    }

    @Test
    void commitKeepsEveryStatement() throws SQLException {
        String result = SqliteTransaction.run(conn, () -> {
            insert("first");
            insert("second");
            return SqliteTransaction.commit("stored");
        });

        assertEquals("stored", result);
        assertStoredNotes(2);
    }

    @Test
    void rollBackKeepsNothingAndStillReturnsTheResult() throws SQLException {
        String result = SqliteTransaction.run(conn, () -> {
            insert("first");
            return SqliteTransaction.rollBack("refused");
        });

        assertEquals("refused", result);
        assertStoredNotes(0);
    }

    @Test
    void sqlFailureRollsBack() throws SQLException {
        assertThrows(SQLException.class, () -> SqliteTransaction.run(conn, () -> {
            insert("first");
            insert(null);
            return SqliteTransaction.commit(null);
        }));

        assertStoredNotes(0);
    }

    @Test
    void unexpectedExceptionRollsBack() throws SQLException {
        IllegalStateException unexpected = new IllegalStateException("unexpected");

        assertSame(unexpected, assertThrows(IllegalStateException.class, () -> SqliteTransaction.run(conn, () -> {
            insert("first");
            throw unexpected;
        })));

        assertStoredNotes(0);
    }

    @Test
    void errorRollsBack() throws SQLException {
        AssertionError unexpected = new AssertionError("unexpected");

        assertSame(unexpected, assertThrows(AssertionError.class, () -> SqliteTransaction.run(conn, () -> {
            insert("first");
            throw unexpected;
        })));

        assertStoredNotes(0);
    }

    private void insert(String text) throws SQLException {
        try (var ps = conn.prepareStatement("INSERT INTO notes(text) VALUES(?)")) {
            ps.setString(1, text);
            ps.executeUpdate();
        }
    }

    private void assertStoredNotes(int expected) throws SQLException {
        assertTrue(conn.getAutoCommit(), "the next statement must not join an old transaction");
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM notes")) {
            assertTrue(rs.next());
            assertEquals(expected, rs.getInt(1));
        }
    }
}
