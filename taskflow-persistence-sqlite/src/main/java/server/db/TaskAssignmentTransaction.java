package server.db;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import protocol.MessageValidator;
import protocol.TaskAssignMessage;
import server.db.BrokerOutboxStore.CommittedTaskAssignment;
import server.db.BrokerOutboxStore.OutboxMessage;
import server.db.BrokerOutboxStore.OutboxRecord;
import server.db.BrokerOutboxStore.TaskAssignmentCommit;
import server.db.JobStateStore.DurableTransitionOutcome;
import server.db.TaskTable.PersistedTaskIdentity;
import server.job.AssignmentIdentity;
import transport.TransportRoute;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;

import static server.db.SqliteTransaction.commit;
import static server.db.SqliteTransaction.rollBack;

/**
 * Gives a pending task to a worker, and extends the lease while that worker is
 * still busy.
 *
 * <p>Every assignment raises the task's attempt number and stores a new assignment
 * ID. {@link TaskResultTransaction} later compares both, which is what stops a
 * late result of an older assignment.</p>
 */
final class TaskAssignmentTransaction {
    private static final Logger LOGGER = LoggerFactory.getLogger(DatabaseManager.class);

    private final Connection conn;
    private final TaskTable tasks;
    private final TaskAttemptTable attempts;
    private final BrokerOutboxTable outbox;

    TaskAssignmentTransaction(Connection conn,
                              TaskTable tasks,
                              TaskAttemptTable attempts,
                              BrokerOutboxTable outbox) {
        this.conn = conn;
        this.tasks = tasks;
        this.attempts = attempts;
        this.outbox = outbox;
    }

    /** Stores an assignment whose identity the caller has already chosen. */
    DurableTransitionOutcome commitAssignment(AssignmentIdentity assignment,
                                              long startedAt,
                                              String leaseOwnerId) throws SQLException {
        return SqliteTransaction.run(conn, () -> markAssigned(assignment, startedAt, leaseOwnerId)
                ? commit(DurableTransitionOutcome.COMMITTED)
                : rollBack(classifyAssignment(assignment, startedAt, leaseOwnerId)));
    }

    /**
     * Stores the next assignment of the task together with the TASK_ASSIGN
     * message that carries it. Empty means that nothing was stored.
     */
    Optional<CommittedTaskAssignment> commitAssignmentWithMessage(String taskId,
                                                                  String peerId,
                                                                  long startedAt,
                                                                  String leaseOwnerId,
                                                                  long leaseExpiresAt,
                                                                  String assignmentId,
                                                                  OutboxMessage messageTemplate) throws SQLException {
        if (!outboxTemplateMatchesTask(messageTemplate, taskId, peerId)) {
            LOGGER.warn("event=task_assignment_persistence_rejected task_id={} reason=invalid_outbox_template",
                    taskId);
            return Optional.empty();
        }
        return SqliteTransaction.run(conn, () -> {
            Optional<AssignmentIdentity> next = nextAssignment(taskId, peerId, leaseExpiresAt, assignmentId);
            if (next.isEmpty()) {
                return rollBack(Optional.empty());
            }
            AssignmentIdentity assignment = next.get();
            OutboxMessage message = assignmentOutboxMessage(messageTemplate, assignment);
            if (!markAssigned(assignment, startedAt, leaseOwnerId)) {
                return rollBack(Optional.empty());
            }
            OutboxRecord record = outbox.insert(message, startedAt);
            return commit(Optional.of(new CommittedTaskAssignment(assignment, record)));
        });
    }

    /**
     * Says what the database holds after {@link #commitAssignmentWithMessage}
     * stored nothing. The same assignment with the same message counts as already
     * applied.
     */
    TaskAssignmentCommit classifyAssignmentWithMessage(String taskId,
                                                       String peerId,
                                                       long startedAt,
                                                       String leaseOwnerId,
                                                       long leaseExpiresAt,
                                                       String assignmentId,
                                                       OutboxMessage messageTemplate) throws SQLException {
        Optional<PersistedTaskIdentity> stored = tasks.loadIdentity(taskId);
        if (stored.isEmpty()) {
            return new TaskAssignmentCommit(DurableTransitionOutcome.UNKNOWN_ENTITY, null);
        }
        PersistedTaskIdentity identity = stored.get();
        if ("PENDING".equals(identity.status())) {
            return new TaskAssignmentCommit(DurableTransitionOutcome.STORAGE_FAILURE, null);
        }
        boolean exactAssignment = "ASSIGNED".equals(identity.status())
                && Objects.equals(identity.assignmentId(), assignmentId)
                && Objects.equals(identity.assignedPeerId(), peerId)
                && identity.startedAt() == startedAt
                && Objects.equals(identity.leaseOwnerId(), leaseOwnerId == null ? "" : leaseOwnerId)
                && identity.leaseExpiresAt() == leaseExpiresAt;
        if (!exactAssignment) {
            return new TaskAssignmentCommit(DurableTransitionOutcome.STALE_STATE, null);
        }
        AssignmentIdentity assignment = new AssignmentIdentity(
                taskId,
                identity.attemptNumber(),
                assignmentId,
                peerId,
                leaseExpiresAt
        );
        return outbox.findExact(assignmentOutboxMessage(messageTemplate, assignment))
                .map(record -> new TaskAssignmentCommit(
                        DurableTransitionOutcome.ALREADY_APPLIED,
                        new CommittedTaskAssignment(assignment, record)
                ))
                .orElseGet(() -> new TaskAssignmentCommit(DurableTransitionOutcome.STALE_STATE, null));
    }

    /** Moves the lease of one exact running assignment to a later time. */
    DurableTransitionOutcome extendLease(String taskId,
                                         int attemptNumber,
                                         String assignmentId,
                                         String assignedPeerId,
                                         long leaseExpiresAt) throws SQLException {
        String updateTaskSql = """
                UPDATE tasks
                SET lease_expires_at=?
                WHERE task_id=?
                  AND status='ASSIGNED'
                  AND attempt_number=?
                  AND assignment_id=?
                  AND assigned_peer_id=?
                  AND lease_expires_at<?
                """;
        String updateAttemptSql = """
                UPDATE task_attempts
                SET lease_expires_at=?
                WHERE task_id=?
                  AND attempt_number=?
                  AND assignment_id=?
                  AND peer_id=?
                  AND outcome='RUNNING'
                """;
        return SqliteTransaction.run(conn, () -> {
            try (PreparedStatement updateTask = conn.prepareStatement(updateTaskSql);
                 PreparedStatement updateAttempt = conn.prepareStatement(updateAttemptSql)) {
                updateTask.setLong(1, leaseExpiresAt);
                updateTask.setString(2, taskId);
                updateTask.setInt(3, attemptNumber);
                updateTask.setString(4, assignmentId);
                updateTask.setString(5, assignedPeerId);
                updateTask.setLong(6, leaseExpiresAt);
                if (updateTask.executeUpdate() == 0) {
                    return rollBack(classifyLeaseExtension(
                            taskId,
                            attemptNumber,
                            assignmentId,
                            assignedPeerId
                    ));
                }
                updateAttempt.setLong(1, leaseExpiresAt);
                updateAttempt.setString(2, taskId);
                updateAttempt.setInt(3, attemptNumber);
                updateAttempt.setString(4, assignmentId);
                updateAttempt.setString(5, assignedPeerId);
                return updateAttempt.executeUpdate() == 1
                        ? commit(DurableTransitionOutcome.COMMITTED)
                        : rollBack(DurableTransitionOutcome.STORAGE_FAILURE);
            }
        });
    }

    private boolean markAssigned(AssignmentIdentity assignment,
                                 long startedAt,
                                 String leaseOwnerId) throws SQLException {
        String updateTaskSql = """
                UPDATE tasks
                SET status='ASSIGNED',
                    assigned_peer_id=?,
                    started_at=?,
                    lease_owner_id=?,
                    lease_expires_at=?,
                    attempt_number=?,
                    assignment_id=?
                WHERE task_id=? AND status='PENDING' AND attempt_number < ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(updateTaskSql)) {
            ps.setString(1, assignment.workerId());
            ps.setLong(2, startedAt);
            ps.setString(3, leaseOwnerId == null ? "" : leaseOwnerId);
            ps.setLong(4, assignment.leaseExpiresAtEpochMillis());
            ps.setInt(5, assignment.attemptNumber());
            ps.setString(6, assignment.assignmentId());
            ps.setString(7, assignment.taskId());
            ps.setInt(8, assignment.attemptNumber());
            return ps.executeUpdate() > 0 && attempts.insertRunning(assignment, startedAt);
        }
    }

    /** Empty unless the task is pending. */
    private Optional<AssignmentIdentity> nextAssignment(String taskId,
                                                        String peerId,
                                                        long leaseExpiresAt,
                                                        String assignmentId) throws SQLException {
        String sql = "SELECT attempt_number FROM tasks WHERE task_id=? AND status='PENDING'";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                int nextAttemptNumber;
                try {
                    nextAttemptNumber = Math.incrementExact(rs.getInt("attempt_number"));
                } catch (ArithmeticException e) {
                    throw new SQLException("Assignment attempt number overflow for task " + taskId, e);
                }
                return Optional.of(new AssignmentIdentity(
                        taskId,
                        nextAttemptNumber,
                        assignmentId,
                        peerId,
                        leaseExpiresAt
                ));
            }
        }
    }

    private DurableTransitionOutcome classifyAssignment(AssignmentIdentity requested,
                                                        long startedAt,
                                                        String leaseOwnerId) throws SQLException {
        Optional<PersistedTaskIdentity> stored = tasks.loadIdentity(requested.taskId());
        if (stored.isEmpty()) {
            return DurableTransitionOutcome.UNKNOWN_ENTITY;
        }
        PersistedTaskIdentity identity = stored.get();
        boolean exactAssignment = "ASSIGNED".equals(identity.status())
                && identity.belongsTo(
                        requested.attemptNumber(),
                        requested.assignmentId(),
                        requested.workerId()
                )
                && identity.startedAt() == startedAt
                && Objects.equals(identity.leaseOwnerId(), leaseOwnerId == null ? "" : leaseOwnerId)
                && identity.leaseExpiresAt() == requested.leaseExpiresAtEpochMillis();
        return exactAssignment
                ? DurableTransitionOutcome.ALREADY_APPLIED
                : DurableTransitionOutcome.STALE_STATE;
    }

    /** The exact running assignment can only be refused because its lease is late enough. */
    private DurableTransitionOutcome classifyLeaseExtension(String taskId,
                                                            int attemptNumber,
                                                            String assignmentId,
                                                            String assignedPeerId) throws SQLException {
        Optional<PersistedTaskIdentity> stored = tasks.loadIdentity(taskId);
        if (stored.isEmpty()) {
            return DurableTransitionOutcome.UNKNOWN_ENTITY;
        }
        PersistedTaskIdentity identity = stored.get();
        boolean exactAssignment = "ASSIGNED".equals(identity.status())
                && identity.belongsTo(attemptNumber, assignmentId, assignedPeerId);
        return exactAssignment
                ? DurableTransitionOutcome.ALREADY_APPLIED
                : DurableTransitionOutcome.STALE_STATE;
    }

    private static boolean outboxTemplateMatchesTask(OutboxMessage message,
                                                     String taskId,
                                                     String peerId) {
        return message != null
                && message.route() == TransportRoute.TASK_ASSIGN
                && Objects.equals(peerId, message.peerNodeId())
                && message.message() instanceof TaskAssignMessage assignment
                && Objects.equals(taskId, assignment.getTaskId());
    }

    private static OutboxMessage assignmentOutboxMessage(OutboxMessage template,
                                                         AssignmentIdentity identity) {
        TaskAssignMessage assignmentTemplate = (TaskAssignMessage) template.message();
        TaskAssignMessage assignment = assignmentTemplate.withAssignmentIdentity(
                identity.attemptNumber(),
                identity.assignmentId(),
                identity.leaseExpiresAtEpochMillis()
        );
        MessageValidator.validate(assignment);
        return new OutboxMessage(
                template.route(),
                template.peerNodeId(),
                template.fromNodeId(),
                assignment
        );
    }
}
