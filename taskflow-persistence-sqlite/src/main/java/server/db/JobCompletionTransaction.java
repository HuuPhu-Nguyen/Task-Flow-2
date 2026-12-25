package server.db;

import server.db.BrokerOutboxStore.OutboxCommit;
import server.db.BrokerOutboxStore.OutboxMessage;
import server.db.BrokerOutboxStore.OutboxRecord;
import server.db.JobStateStore.DurableTransitionOutcome;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static server.db.PayloadJson.toJson;
import static server.db.SqliteTransaction.commit;
import static server.db.SqliteTransaction.rollBack;

/**
 * Ends a job: completed with its final result, or failed together with its open
 * tasks. The JOB_RESULT message for the requester can be stored in the same
 * transaction, so a crash loses neither or both.
 */
final class JobCompletionTransaction {
    private final Connection conn;
    private final JobTable jobs;
    private final TaskTable tasks;
    private final BrokerOutboxTable outbox;

    JobCompletionTransaction(Connection conn, JobTable jobs, TaskTable tasks, BrokerOutboxTable outbox) {
        this.conn = conn;
        this.jobs = jobs;
        this.tasks = tasks;
        this.outbox = outbox;
    }

    DurableTransitionOutcome commitCompleted(String jobId,
                                             Object resultPayload,
                                             long completedAt) throws SQLException {
        return jobs.markCompleted(jobId, resultPayload, completedAt)
                ? DurableTransitionOutcome.COMMITTED
                : classifyCompleted(jobId, resultPayload);
    }

    /** Empty means that nothing was stored. */
    Optional<OutboxRecord> commitCompletedWithMessage(String jobId,
                                                      Object resultPayload,
                                                      OutboxMessage message) throws SQLException {
        return SqliteTransaction.run(conn, () -> {
            if (!jobs.markCompleted(jobId, resultPayload, System.currentTimeMillis())) {
                return rollBack(Optional.empty());
            }
            return commit(Optional.of(outbox.insert(message, System.currentTimeMillis())));
        });
    }

    /** Says what the database holds after {@link #commitCompletedWithMessage} stored nothing. */
    OutboxCommit classifyCompletedWithMessage(String jobId,
                                              Object resultPayload,
                                              OutboxMessage message) throws SQLException {
        String status = jobs.status(jobId);
        if ("RUNNING".equals(status) || "FINALIZING".equals(status)) {
            return new OutboxCommit(DurableTransitionOutcome.STORAGE_FAILURE, null);
        }
        return withStoredMessage(classifyCompleted(jobId, resultPayload), message);
    }

    /** A listed task that has failed before is no obstacle. */
    DurableTransitionOutcome commitFailed(String jobId,
                                          Collection<JobStateStore.TaskFailureUpdate> taskFailures,
                                          long completedAt) throws SQLException {
        Collection<JobStateStore.TaskFailureUpdate> failures = taskFailures == null ? List.of() : taskFailures;
        return SqliteTransaction.run(conn, () -> {
            String jobStatus = jobs.status(jobId);
            if (!"RUNNING".equals(jobStatus)) {
                return rollBack(classifyNotRunning(
                        jobId,
                        jobStatus,
                        failures.stream().map(JobStateStore.TaskFailureUpdate::taskId).toList()
                ));
            }
            for (JobStateStore.TaskFailureUpdate failure : failures) {
                if (tasks.markFailed(
                        failure.taskId(),
                        failure.outcome(),
                        failure.failureReason(),
                        failure.finishedAt()
                )) {
                    continue;
                }
                String taskStatus = tasks.status(failure.taskId());
                if (!"FAILED".equals(taskStatus)) {
                    return rollBack(taskStatus.isEmpty()
                            ? DurableTransitionOutcome.UNKNOWN_ENTITY
                            : DurableTransitionOutcome.STALE_STATE);
                }
            }
            return jobs.markFailed(jobId, completedAt)
                    ? commit(DurableTransitionOutcome.COMMITTED)
                    : rollBack(DurableTransitionOutcome.STALE_STATE);
        });
    }

    /** Empty means that nothing was stored. */
    Optional<OutboxRecord> commitFailedWithMessage(String jobId,
                                                   Collection<BrokerOutboxStore.TaskFailureUpdate> taskFailures,
                                                   OutboxMessage message) throws SQLException {
        Collection<BrokerOutboxStore.TaskFailureUpdate> failures = taskFailures == null ? List.of() : taskFailures;
        return SqliteTransaction.run(conn, () -> {
            for (BrokerOutboxStore.TaskFailureUpdate failure : failures) {
                if (!tasks.markFailed(
                        failure.taskId(),
                        failure.outcome(),
                        failure.failureReason(),
                        failure.finishedAt()
                )) {
                    return rollBack(Optional.empty());
                }
            }
            if (!jobs.markFailed(jobId, System.currentTimeMillis())) {
                return rollBack(Optional.empty());
            }
            return commit(Optional.of(outbox.insert(message, System.currentTimeMillis())));
        });
    }

    /** Says what the database holds after {@link #commitFailedWithMessage} stored nothing. */
    OutboxCommit classifyFailedWithMessage(String jobId,
                                           Collection<BrokerOutboxStore.TaskFailureUpdate> taskFailures,
                                           OutboxMessage message) throws SQLException {
        String status = jobs.status(jobId);
        if ("RUNNING".equals(status)) {
            return new OutboxCommit(DurableTransitionOutcome.STORAGE_FAILURE, null);
        }
        List<String> failedTaskIds = taskFailures == null
                ? List.of()
                : taskFailures.stream().map(BrokerOutboxStore.TaskFailureUpdate::taskId).toList();
        return withStoredMessage(classifyNotRunning(jobId, status, failedTaskIds), message);
    }

    private DurableTransitionOutcome classifyCompleted(String jobId, Object resultPayload) throws SQLException {
        String sql = "SELECT status, result_payload_json FROM jobs WHERE job_id=?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, jobId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return DurableTransitionOutcome.UNKNOWN_ENTITY;
                }
                boolean exactCompletion = "COMPLETED".equals(rs.getString("status"))
                        && Objects.equals(rs.getString("result_payload_json"), toJson(resultPayload));
                return exactCompletion
                        ? DurableTransitionOutcome.ALREADY_APPLIED
                        : DurableTransitionOutcome.STALE_STATE;
            }
        }
    }

    /** Explains why a job cannot fail any more. The empty status is an unknown job. */
    private DurableTransitionOutcome classifyNotRunning(String jobId,
                                                        String jobStatus,
                                                        List<String> failedTaskIds) throws SQLException {
        if (jobStatus.isEmpty()) {
            return DurableTransitionOutcome.UNKNOWN_ENTITY;
        }
        return "FAILED".equals(jobStatus)
                ? classifyFailedTasks(jobId, failedTaskIds)
                : DurableTransitionOutcome.STALE_STATE;
    }

    private DurableTransitionOutcome classifyFailedTasks(String jobId, List<String> taskIds) throws SQLException {
        String sql = "SELECT status FROM tasks WHERE task_id=? AND job_id=?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            for (String taskId : taskIds) {
                ps.setString(1, taskId);
                ps.setString(2, jobId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return DurableTransitionOutcome.UNKNOWN_ENTITY;
                    }
                    if (!"FAILED".equals(rs.getString("status"))) {
                        return DurableTransitionOutcome.STALE_STATE;
                    }
                }
            }
        }
        return DurableTransitionOutcome.ALREADY_APPLIED;
    }

    /** A state that was already applied only counts with the message that belongs to it. */
    private OutboxCommit withStoredMessage(DurableTransitionOutcome stateOutcome,
                                           OutboxMessage message) throws SQLException {
        if (stateOutcome != DurableTransitionOutcome.ALREADY_APPLIED) {
            return new OutboxCommit(stateOutcome, null);
        }
        return outbox.findExact(message)
                .map(record -> new OutboxCommit(DurableTransitionOutcome.ALREADY_APPLIED, record))
                .orElseGet(() -> new OutboxCommit(DurableTransitionOutcome.STALE_STATE, null));
    }
}
