package server.db;

import server.db.JobStateStore.TaskAttemptOutcome;
import server.db.JobStateStore.TaskAttemptRecord;
import server.job.AssignmentIdentity;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.function.Consumer;

/**
 * Statements on the {@code task_attempts} table: one row for every time a task
 * was given to a worker, and how that ended.
 *
 * <p>They run inside the caller's transaction and never end it.</p>
 */
final class TaskAttemptTable {
    private final Connection conn;

    TaskAttemptTable(Connection conn) {
        this.conn = conn;
    }

    boolean insertRunning(AssignmentIdentity identity, long startedAt) throws SQLException {
        String sql = """
                INSERT INTO task_attempts(
                    job_id,
                    task_id,
                    attempt_number,
                    assignment_id,
                    peer_id,
                    started_at,
                    lease_expires_at,
                    outcome,
                    failure_reason
                )
                SELECT
                    job_id,
                    task_id,
                    ?,
                    ?,
                    ?,
                    ?,
                    ?,
                    'RUNNING',
                    ''
                FROM tasks
                WHERE task_id=?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, identity.attemptNumber());
            ps.setString(2, identity.assignmentId());
            ps.setString(3, identity.workerId());
            ps.setLong(4, startedAt);
            ps.setLong(5, identity.leaseExpiresAtEpochMillis());
            ps.setString(6, identity.taskId());
            return ps.executeUpdate() > 0;
        }
    }

    /** Closes one exact running attempt. False means that it is not running. */
    boolean finish(String taskId,
                   int attemptNumber,
                   String assignmentId,
                   String assignedPeerId,
                   long finishedAt,
                   long durationMs,
                   TaskAttemptOutcome outcome,
                   String failureReason) throws SQLException {
        String sql = """
                UPDATE task_attempts
                SET outcome=?,
                    finished_at=?,
                    duration_ms=?,
                    failure_reason=?
                WHERE task_id=?
                  AND attempt_number=?
                  AND assignment_id=?
                  AND peer_id=?
                  AND outcome='RUNNING'
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, normalizeFinishedOutcome(outcome).name());
            ps.setLong(2, finishedAt);
            ps.setLong(3, Math.max(0L, durationMs));
            ps.setString(4, failureReason == null ? "" : failureReason);
            ps.setString(5, taskId);
            ps.setInt(6, attemptNumber);
            ps.setString(7, assignmentId);
            ps.setString(8, assignedPeerId);
            return ps.executeUpdate() == 1;
        }
    }

    /** How long one exact attempt has been running. */
    long runningDuration(String taskId,
                         int attemptNumber,
                         String assignmentId,
                         String assignedPeerId,
                         long finishedAt) throws SQLException {
        String sql = """
                SELECT started_at
                FROM task_attempts
                WHERE task_id=?
                  AND attempt_number=?
                  AND assignment_id=?
                  AND peer_id=?
                  AND outcome='RUNNING'
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, taskId);
            ps.setInt(2, attemptNumber);
            ps.setString(3, assignmentId);
            ps.setString(4, assignedPeerId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Math.max(0L, finishedAt - rs.getLong("started_at")) : 0L;
            }
        }
    }

    boolean hasOutcome(String taskId,
                       int attemptNumber,
                       String assignmentId,
                       String assignedPeerId,
                       TaskAttemptOutcome outcome) throws SQLException {
        String sql = """
                SELECT 1
                FROM task_attempts
                WHERE task_id=?
                  AND attempt_number=?
                  AND assignment_id=?
                  AND peer_id=?
                  AND outcome=?
                LIMIT 1
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, taskId);
            ps.setInt(2, attemptNumber);
            ps.setString(3, assignmentId);
            ps.setString(4, assignedPeerId);
            ps.setString(5, normalizeFinishedOutcome(outcome).name());
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    boolean hasRunning(String taskId) throws SQLException {
        String sql = "SELECT 1 FROM task_attempts WHERE task_id=? AND outcome='RUNNING' LIMIT 1";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    /**
     * Closes the newest running attempt of a task, whichever it is. Only for
     * callers that end the task for every worker, such as recovery after a
     * restart.
     */
    boolean finishNewestRunning(String taskId,
                                long finishedAt,
                                TaskAttemptOutcome outcome,
                                String failureReason) throws SQLException {
        String sql = """
                UPDATE task_attempts
                SET outcome=?,
                    finished_at=?,
                    duration_ms=?,
                    failure_reason=?
                WHERE attempt_id=(
                    SELECT attempt_id
                    FROM task_attempts
                    WHERE task_id=? AND outcome='RUNNING'
                    ORDER BY attempt_number DESC
                    LIMIT 1
                )
                """;
        long durationMs = newestRunningDuration(taskId, finishedAt);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, normalizeFinishedOutcome(outcome).name());
            ps.setLong(2, finishedAt);
            ps.setLong(3, durationMs);
            ps.setString(4, failureReason == null ? "" : failureReason);
            ps.setString(5, taskId);
            return ps.executeUpdate() > 0;
        }
    }

    private long newestRunningDuration(String taskId, long finishedAt) throws SQLException {
        String sql = """
                SELECT started_at
                FROM task_attempts
                WHERE task_id=? AND outcome='RUNNING'
                ORDER BY attempt_number DESC
                LIMIT 1
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return 0L;
                }
                return Math.max(0L, finishedAt - rs.getLong("started_at"));
            }
        }
    }

    void readForJob(String jobId, Consumer<TaskAttemptRecord> attempts) throws SQLException {
        String sql = """
                SELECT
                    job_id,
                    task_id,
                    attempt_number,
                    assignment_id,
                    peer_id,
                    started_at,
                    lease_expires_at,
                    finished_at,
                    duration_ms,
                    outcome,
                    failure_reason
                FROM task_attempts
                WHERE job_id=?
                ORDER BY task_id ASC, attempt_number ASC
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, jobId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    attempts.accept(new TaskAttemptRecord(
                            rs.getString("job_id"),
                            rs.getString("task_id"),
                            rs.getInt("attempt_number"),
                            rs.getString("assignment_id"),
                            rs.getString("peer_id"),
                            rs.getLong("started_at"),
                            rs.getLong("lease_expires_at"),
                            rs.getLong("finished_at"),
                            rs.getLong("duration_ms"),
                            attemptOutcomeFromDb(rs.getString("outcome")),
                            rs.getString("failure_reason")
                    ));
                }
            }
        }
    }

    private static TaskAttemptOutcome attemptOutcomeFromDb(String value) {
        if (value == null || value.isBlank()) {
            return TaskAttemptOutcome.JOB_FAILED;
        }
        try {
            return TaskAttemptOutcome.valueOf(value);
        } catch (IllegalArgumentException ignored) {
            return TaskAttemptOutcome.JOB_FAILED;
        }
    }

    /** Uses the fallback when the given outcome does not describe a failure. */
    static TaskAttemptOutcome normalizeFailureOutcome(TaskAttemptOutcome outcome,
                                                      TaskAttemptOutcome fallback) {
        if (outcome == null || outcome == TaskAttemptOutcome.RUNNING || outcome == TaskAttemptOutcome.SUCCEEDED) {
            return fallback;
        }
        return outcome;
    }

    private static TaskAttemptOutcome normalizeFinishedOutcome(TaskAttemptOutcome outcome) {
        if (outcome == null || outcome == TaskAttemptOutcome.RUNNING) {
            return TaskAttemptOutcome.JOB_FAILED;
        }
        return outcome;
    }
}
