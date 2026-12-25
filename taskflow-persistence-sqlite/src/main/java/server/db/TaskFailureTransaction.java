package server.db;

import server.db.JobStateStore.DurableTransitionOutcome;
import server.db.JobStateStore.TaskAttemptOutcome;
import server.db.TaskTable.PersistedTaskIdentity;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Optional;

import static server.db.SqliteTransaction.commit;
import static server.db.SqliteTransaction.rollBack;

/**
 * Ends a failed attempt of a task: back to pending for another try, or failed for
 * good. Like a result, a failure only counts if it comes from the current
 * assignment.
 */
final class TaskFailureTransaction {
    private final Connection conn;
    private final TaskTable tasks;
    private final TaskAttemptTable attempts;

    TaskFailureTransaction(Connection conn, TaskTable tasks, TaskAttemptTable attempts) {
        this.conn = conn;
        this.tasks = tasks;
        this.attempts = attempts;
    }

    DurableTransitionOutcome commitAssignedFailure(String taskId,
                                                   int attemptNumber,
                                                   String assignmentId,
                                                   String assignedPeerId,
                                                   int retryCount,
                                                   TaskAttemptOutcome outcome,
                                                   String failureReason,
                                                   long finishedAt) throws SQLException {
        if (!endsAnAssignment(outcome) || retryCount < 0) {
            return DurableTransitionOutcome.STALE_STATE;
        }
        boolean terminal = outcome == TaskAttemptOutcome.TERMINAL_FAILURE;
        String updateTaskSql = terminal
                ? """
                  UPDATE tasks
                  SET status='FAILED',
                      completed_at=?,
                      lease_owner_id='',
                      lease_expires_at=0,
                      retry_count=?
                  WHERE task_id=?
                    AND status='ASSIGNED'
                    AND attempt_number=?
                    AND assignment_id=?
                    AND assigned_peer_id=?
                  """
                : """
                  UPDATE tasks
                  SET status='PENDING',
                      assigned_peer_id=NULL,
                      assignment_id=NULL,
                      started_at=NULL,
                      completed_at=NULL,
                      duration_ms=NULL,
                      lease_owner_id='',
                      lease_expires_at=0,
                      retry_count=?
                  WHERE task_id=?
                    AND status='ASSIGNED'
                    AND attempt_number=?
                    AND assignment_id=?
                    AND assigned_peer_id=?
                  """;
        return SqliteTransaction.run(conn, () -> {
            try (PreparedStatement ps = conn.prepareStatement(updateTaskSql)) {
                int parameter = 1;
                if (terminal) {
                    ps.setLong(parameter++, finishedAt);
                }
                ps.setInt(parameter++, retryCount);
                ps.setString(parameter++, taskId);
                ps.setInt(parameter++, attemptNumber);
                ps.setString(parameter++, assignmentId);
                ps.setString(parameter, assignedPeerId);
                if (ps.executeUpdate() == 0) {
                    return rollBack(classifyRefusedFailure(
                            taskId,
                            attemptNumber,
                            assignmentId,
                            assignedPeerId,
                            retryCount,
                            outcome
                    ));
                }
            }
            boolean attemptFinished = attempts.finish(
                    taskId,
                    attemptNumber,
                    assignmentId,
                    assignedPeerId,
                    finishedAt,
                    attempts.runningDuration(
                            taskId,
                            attemptNumber,
                            assignmentId,
                            assignedPeerId,
                            finishedAt
                    ),
                    outcome,
                    failureReason
            );
            return attemptFinished
                    ? commit(DurableTransitionOutcome.COMMITTED)
                    : rollBack(DurableTransitionOutcome.STORAGE_FAILURE);
        });
    }

    private DurableTransitionOutcome classifyRefusedFailure(String taskId,
                                                            int attemptNumber,
                                                            String assignmentId,
                                                            String assignedPeerId,
                                                            int retryCount,
                                                            TaskAttemptOutcome outcome) throws SQLException {
        Optional<PersistedTaskIdentity> stored = tasks.loadIdentity(taskId);
        if (stored.isEmpty()) {
            return DurableTransitionOutcome.UNKNOWN_ENTITY;
        }
        PersistedTaskIdentity identity = stored.get();
        String expectedStatus = outcome == TaskAttemptOutcome.TERMINAL_FAILURE ? "FAILED" : "PENDING";
        boolean alreadyApplied = expectedStatus.equals(identity.status())
                && identity.retryCount() == retryCount
                && identity.attemptNumber() == attemptNumber
                && attempts.hasOutcome(taskId, attemptNumber, assignmentId, assignedPeerId, outcome);
        return alreadyApplied
                ? DurableTransitionOutcome.ALREADY_APPLIED
                : DurableTransitionOutcome.STALE_STATE;
    }

    private static boolean endsAnAssignment(TaskAttemptOutcome outcome) {
        return outcome == TaskAttemptOutcome.RETRY_SCHEDULED
                || outcome == TaskAttemptOutcome.DISPATCH_FAILED
                || outcome == TaskAttemptOutcome.TERMINAL_FAILURE;
    }
}
