package server.db;

import server.db.DatabaseManager.TaskRecord;
import server.db.JobStateStore.TaskAttemptOutcome;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Statements on the {@code tasks} table that more than one transaction needs.
 *
 * <p>They run inside the caller's transaction and never end it. The conditional
 * updates that assign a task or accept its result are in the transaction classes,
 * next to the commit they protect.</p>
 */
final class TaskTable {
    private final Connection conn;
    private final TaskAttemptTable attempts;

    TaskTable(Connection conn, TaskAttemptTable attempts) {
        this.conn = conn;
        this.attempts = attempts;
    }

    /** The stored status of a task and the assignment it belongs to. */
    record PersistedTaskIdentity(String status,
                                 int attemptNumber,
                                 String assignmentId,
                                 String assignedPeerId,
                                 int retryCount,
                                 long startedAt,
                                 String leaseOwnerId,
                                 long leaseExpiresAt) {
        /** True only if the attempt, the assignment ID and the worker all match. */
        boolean belongsTo(int attemptNumber, String assignmentId, String assignedPeerId) {
            return this.attemptNumber == attemptNumber
                    && Objects.equals(this.assignmentId, assignmentId)
                    && Objects.equals(this.assignedPeerId, assignedPeerId);
        }
    }

    Optional<PersistedTaskIdentity> loadIdentity(String taskId) throws SQLException {
        String sql = """
                SELECT status,
                       attempt_number,
                       assignment_id,
                       assigned_peer_id,
                       retry_count,
                       started_at,
                       lease_owner_id,
                       lease_expires_at
                FROM tasks
                WHERE task_id=?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(new PersistedTaskIdentity(
                        rs.getString("status"),
                        rs.getInt("attempt_number"),
                        rs.getString("assignment_id"),
                        rs.getString("assigned_peer_id"),
                        rs.getInt("retry_count"),
                        rs.getLong("started_at"),
                        rs.getString("lease_owner_id"),
                        rs.getLong("lease_expires_at")
                ));
            }
        }
    }

    /** Returns an empty text for an unknown task. */
    String status(String taskId) throws SQLException {
        String sql = "SELECT status FROM tasks WHERE task_id=?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString("status") : "";
            }
        }
    }

    /** Fails a task that has not ended yet, together with its running attempt. */
    boolean markFailed(String taskId,
                       TaskAttemptOutcome outcome,
                       String failureReason,
                       long finishedAt) throws SQLException {
        String sql = """
                UPDATE tasks
                SET status='FAILED',
                    completed_at=?,
                    lease_owner_id='',
                    lease_expires_at=0
                WHERE task_id=? AND status NOT IN ('COMPLETED', 'FAILED')
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            if (attempts.hasRunning(taskId)
                    && !attempts.finishNewestRunning(
                    taskId,
                    finishedAt,
                    TaskAttemptTable.normalizeFailureOutcome(
                            outcome,
                            TaskAttemptOutcome.TERMINAL_FAILURE
                    ),
                    failureReason
            )) {
                return false;
            }
            ps.setLong(1, finishedAt);
            ps.setString(2, taskId);
            return ps.executeUpdate() > 0;
        }
    }

    void readForJob(String jobId, Consumer<TaskRecord> tasks) throws SQLException {
        String sql = "SELECT * FROM tasks WHERE job_id=? ORDER BY started_at ASC";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, jobId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    tasks.accept(new TaskRecord(
                            rs.getString("task_id"),
                            rs.getString("job_id"),
                            rs.getString("assigned_peer_id"),
                            rs.getString("status"),
                            rs.getLong("started_at"),
                            rs.getLong("completed_at"),
                            rs.getLong("duration_ms"),
                            rs.getInt("retry_count"),
                            rs.getString("lease_owner_id"),
                            rs.getLong("lease_expires_at"),
                            rs.getInt("attempt_number"),
                            rs.getString("assignment_id")
                    ));
                }
            }
        }
    }

    /** Orders tasks by the number at the end of their ID, as in the submitted job. */
    static int compareTaskIds(String left, String right) {
        int indexOrder = Integer.compare(taskIndex(left), taskIndex(right));
        if (indexOrder != 0) {
            return indexOrder;
        }
        if (Objects.equals(left, right)) {
            return 0;
        }
        if (left == null) {
            return 1;
        }
        if (right == null) {
            return -1;
        }
        return left.compareTo(right);
    }

    private static int taskIndex(String taskId) {
        int marker = taskId == null ? -1 : taskId.lastIndexOf('-');
        if (marker < 0 || marker == taskId.length() - 1) {
            return Integer.MAX_VALUE;
        }
        try {
            return Integer.parseInt(taskId.substring(marker + 1));
        } catch (NumberFormatException ignored) {
            return Integer.MAX_VALUE;
        }
    }
}
