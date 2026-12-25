package server.db;

import objectstore.ObjectReference;
import objectstore.TaskFlowObjectKeys;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import protocol.PayloadLimits;
import server.db.JobStateStore.ResultCommitOutcome;
import server.db.JobStateStore.TaskAttemptOutcome;
import server.db.TaskTable.PersistedTaskIdentity;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;

import static server.db.PayloadJson.toTaskResultJson;
import static server.db.SqliteTransaction.commit;
import static server.db.SqliteTransaction.rollBack;

/**
 * Accepts a task result only from the current assignment of the task.
 *
 * <p>The attempt number, the assignment ID and the worker must all still match the
 * stored row. A late result of an older assignment therefore changes nothing, even
 * if the same worker sends it. The result, the end of the attempt and, after the
 * last task, the job's {@code FINALIZING} state are stored together or not at
 * all.</p>
 */
final class TaskResultTransaction {
    private static final Logger LOGGER = LoggerFactory.getLogger(DatabaseManager.class);

    private final Connection conn;
    private final TaskTable tasks;
    private final TaskAttemptTable attempts;

    TaskResultTransaction(Connection conn, TaskTable tasks, TaskAttemptTable attempts) {
        this.conn = conn;
        this.tasks = tasks;
        this.attempts = attempts;
    }

    ResultCommitOutcome commitResult(String taskId,
                                     int attemptNumber,
                                     String assignmentId,
                                     String assignedPeerId,
                                     long completedAt,
                                     long durationMs,
                                     Object resultPayload) throws SQLException {
        String sql = """
                UPDATE tasks
                SET status='COMPLETED',
                    completed_at=?,
                    duration_ms=?,
                    result_payload_json=?,
                    lease_owner_id='',
                    lease_expires_at=0
                WHERE task_id=?
                  AND status='ASSIGNED'
                  AND attempt_number=?
                  AND assignment_id=?
                  AND assigned_peer_id=?
                  AND EXISTS (
                      SELECT 1
                      FROM jobs
                      WHERE jobs.job_id=tasks.job_id
                        AND jobs.status='RUNNING'
                  )
                """;
        return SqliteTransaction.run(conn, () -> {
            Optional<ResultCommitOutcome> foreignOutput = rejectForeignOutput(
                    taskId,
                    attemptNumber,
                    assignmentId,
                    resultPayload
            );
            if (foreignOutput.isPresent()) {
                return rollBack(foreignOutput.get());
            }
            long normalizedDuration = Math.max(0L, durationMs);
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setLong(1, completedAt);
                ps.setLong(2, normalizedDuration);
                ps.setString(3, toTaskResultJson(resultPayload));
                ps.setString(4, taskId);
                ps.setInt(5, attemptNumber);
                ps.setString(6, assignmentId);
                ps.setString(7, assignedPeerId);
                if (ps.executeUpdate() == 0) {
                    return rollBack(classifyRefusedResult(
                            taskId,
                            attemptNumber,
                            assignmentId,
                            assignedPeerId
                    ));
                }
            }
            if (!attempts.finish(
                    taskId,
                    attemptNumber,
                    assignmentId,
                    assignedPeerId,
                    completedAt,
                    normalizedDuration,
                    TaskAttemptOutcome.SUCCEEDED,
                    ""
            )) {
                logStorageFailure(taskId, attemptNumber, assignmentId, assignedPeerId, "attempt_audit_mismatch");
                return rollBack(ResultCommitOutcome.STORAGE_FAILURE);
            }
            if (!persistJobFinalizationIntentIfReady(taskId)) {
                logStorageFailure(
                        taskId,
                        attemptNumber,
                        assignmentId,
                        assignedPeerId,
                        "job_finalization_intent_mismatch"
                );
                return rollBack(ResultCommitOutcome.STORAGE_FAILURE);
            }
            return commit(ResultCommitOutcome.COMMITTED);
        });
    }

    /**
     * Moves the job to {@code FINALIZING} when this was its last open task. False
     * means that the stored job and its tasks contradict each other.
     */
    private boolean persistJobFinalizationIntentIfReady(String taskId) throws SQLException {
        String updateSql = """
                UPDATE jobs
                SET status='FINALIZING'
                WHERE status='RUNNING'
                  AND job_id=(SELECT job_id FROM tasks WHERE task_id=?)
                  AND file_count > 0
                  AND file_count = (
                      SELECT COUNT(*) FROM tasks WHERE tasks.job_id=jobs.job_id
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM tasks
                      WHERE tasks.job_id=jobs.job_id
                        AND (
                            tasks.status<>'COMPLETED'
                            OR tasks.result_payload_json IS NULL
                        )
                  )
                """;
        try (PreparedStatement ps = conn.prepareStatement(updateSql)) {
            ps.setString(1, taskId);
            ps.executeUpdate();
        }

        String stateSql = """
                SELECT jobs.status,
                       jobs.file_count,
                       COUNT(job_tasks.task_id) AS task_count,
                       SUM(CASE WHEN job_tasks.status='COMPLETED' THEN 1 ELSE 0 END)
                           AS completed_count,
                       SUM(CASE WHEN job_tasks.result_payload_json IS NOT NULL THEN 1 ELSE 0 END)
                           AS durable_result_count
                FROM tasks anchor
                JOIN jobs ON jobs.job_id=anchor.job_id
                LEFT JOIN tasks job_tasks ON job_tasks.job_id=jobs.job_id
                WHERE anchor.task_id=?
                GROUP BY jobs.job_id, jobs.status, jobs.file_count
                """;
        try (PreparedStatement ps = conn.prepareStatement(stateSql)) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return false;
                }
                int expectedTasks = rs.getInt("file_count");
                int taskCount = rs.getInt("task_count");
                int completedCount = rs.getInt("completed_count");
                int durableResultCount = rs.getInt("durable_result_count");
                boolean validTaskSet = expectedTasks > 0
                        && taskCount == expectedTasks
                        && completedCount >= 0
                        && completedCount <= expectedTasks
                        && durableResultCount == completedCount;
                if (!validTaskSet) {
                    return false;
                }
                boolean allTasksCompleted = completedCount == expectedTasks;
                return allTasksCompleted
                        ? "FINALIZING".equals(rs.getString("status"))
                        : "RUNNING".equals(rs.getString("status"));
            }
        }
    }

    /** Tells a repeated result of the same assignment from one of an older assignment. */
    private ResultCommitOutcome classifyRefusedResult(String taskId,
                                                      int attemptNumber,
                                                      String assignmentId,
                                                      String assignedPeerId) throws SQLException {
        Optional<PersistedTaskIdentity> stored = tasks.loadIdentity(taskId);
        if (stored.isEmpty()) {
            return ResultCommitOutcome.UNKNOWN_TASK;
        }
        PersistedTaskIdentity identity = stored.get();
        return "COMPLETED".equals(identity.status())
                && identity.belongsTo(attemptNumber, assignmentId, assignedPeerId)
                ? ResultCommitOutcome.DUPLICATE_ALREADY_COMPLETED
                : ResultCommitOutcome.STALE_ASSIGNMENT;
    }

    /**
     * Repeats the protocol check inside the transaction: a result may only name
     * output files that this same assignment wrote. Empty means accepted.
     */
    private Optional<ResultCommitOutcome> rejectForeignOutput(String taskId,
                                                              int attemptNumber,
                                                              String assignmentId,
                                                              Object resultPayload) throws SQLException {
        List<ObjectReference> references = PayloadLimits.objectReferences(resultPayload);
        if (references.isEmpty()) {
            return Optional.empty();
        }
        Optional<String> jobId = loadTaskJobId(taskId);
        if (jobId.isEmpty()) {
            return Optional.of(ResultCommitOutcome.UNKNOWN_TASK);
        }
        String expectedKey = TaskFlowObjectKeys.attemptOutputKey(
                jobId.get(),
                taskId,
                attemptNumber,
                assignmentId
        );
        boolean ownOutput = references.stream().allMatch(reference -> expectedKey.equals(reference.key()));
        return ownOutput ? Optional.empty() : Optional.of(ResultCommitOutcome.STALE_ASSIGNMENT);
    }

    private Optional<String> loadTaskJobId(String taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT job_id FROM tasks WHERE task_id=?"
        )) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getString(1)) : Optional.empty();
            }
        }
    }

    private static void logStorageFailure(String taskId,
                                          int attemptNumber,
                                          String assignmentId,
                                          String assignedPeerId,
                                          String reason) {
        LOGGER.warn(
                "event=result_commit_storage_failure task_id={} attempt_number={} "
                        + "assignment_id={} assigned_peer_id={} reason={}",
                taskId,
                attemptNumber,
                assignmentId,
                assignedPeerId,
                reason
        );
    }
}
