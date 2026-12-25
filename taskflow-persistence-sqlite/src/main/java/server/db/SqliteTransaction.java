package server.db;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Runs one SQLite transaction on the shared connection.
 *
 * <p>The work ends with {@link #commit} or {@link #rollBack}, so every path has to
 * choose one. Any exception rolls back, also an unexpected one: switching
 * auto-commit back on would otherwise commit the half-finished change.</p>
 */
final class SqliteTransaction {
    private SqliteTransaction() {
    }

    @FunctionalInterface
    interface Work<T> {
        End<T> run() throws SQLException;
    }

    /** How the work ends its transaction, and what the caller gets back. */
    record End<T>(boolean committed, T result) {
    }

    static <T> End<T> commit(T result) {
        return new End<>(true, result);
    }

    static <T> End<T> rollBack(T result) {
        return new End<>(false, result);
    }

    static <T> T run(Connection conn, Work<T> work) throws SQLException {
        boolean originalAutoCommit = conn.getAutoCommit();
        conn.setAutoCommit(false);
        try {
            End<T> end = work.run();
            if (end.committed()) {
                conn.commit();
            } else {
                conn.rollback();
            }
            return end.result();
        } catch (SQLException | RuntimeException | Error e) {
            conn.rollback();
            throw e;
        } finally {
            conn.setAutoCommit(originalAutoCommit);
        }
    }
}
