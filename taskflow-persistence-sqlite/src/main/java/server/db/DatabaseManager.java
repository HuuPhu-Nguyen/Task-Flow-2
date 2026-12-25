package server.db;

import objectstore.TaskFlowObjectKeys;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import server.job.AssignmentIdentity;
import server.registry.PeerRegistryRecord;
import server.registry.PeerRegistryStore;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * The coordinator's SQLite store: one connection, used by one caller at a time.
 *
 * <p>Every operation takes this object's lock, runs one statement or one
 * transaction, and turns a storage error into a log line and an outcome that the
 * caller has to handle. The SQL is in the package-private classes next to this
 * one, and they are only called under this lock:</p>
 * <ul>
 *   <li>a {@code ...Transaction} class decides when a change of job or task state
 *       commits,</li>
 *   <li>a {@code ...Table} class holds statements on one table and never ends a
 *       transaction,</li>
 *   <li>{@link SqliteSchema} creates, upgrades and checks the tables.</li>
 * </ul>
 */
public class DatabaseManager implements JobStateStore, PeerRegistryStore, BrokerOutboxStore,
        OrphanOutputStateStore, HistoryRetentionStore, AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(DatabaseManager.class);

    public static final String DB_PATH = "taskflow.db";
    public static final int CURRENT_SCHEMA_VERSION = 15;

    private final Connection conn;
    private final SqliteSchema schema;
    private final JobTable jobs;
    private final TaskTable tasks;
    private final TaskAttemptTable attempts;
    private final BrokerOutboxTable outbox;
    private final PeerRegistryTable peers;
    private final OrphanOutputTable orphanOutputs;
    private final JobSubmissionTransaction jobSubmission;
    private final TaskAssignmentTransaction taskAssignment;
    private final TaskResultTransaction taskResult;
    private final TaskFailureTransaction taskFailure;
    private final JobCompletionTransaction jobCompletion;
    private final StartupRecoveryTransaction startupRecovery;

    public DatabaseManager() throws SQLException {
        this(DB_PATH);
    }

    public DatabaseManager(String dbPath) throws SQLException {
        conn = DriverManager.getConnection("jdbc:sqlite:" + Objects.requireNonNull(dbPath, "dbPath"));
        schema = new SqliteSchema(conn);
        try {
            configureConnection();
            schema.createOrUpgrade();
        } catch (SQLException e) {
            try {
                conn.close();
            } catch (SQLException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw e;
        }
        jobs = new JobTable(conn);
        attempts = new TaskAttemptTable(conn);
        tasks = new TaskTable(conn, attempts);
        outbox = new BrokerOutboxTable(conn);
        peers = new PeerRegistryTable(conn);
        orphanOutputs = new OrphanOutputTable(conn);
        jobSubmission = new JobSubmissionTransaction(conn);
        taskAssignment = new TaskAssignmentTransaction(conn, tasks, attempts, outbox);
        taskResult = new TaskResultTransaction(conn, tasks, attempts);
        taskFailure = new TaskFailureTransaction(conn, tasks, attempts);
        jobCompletion = new JobCompletionTransaction(conn, jobs, tasks, outbox);
        startupRecovery = new StartupRecoveryTransaction(conn, tasks, attempts);
    }

    private void configureConnection() throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("PRAGMA foreign_keys=ON");
            stmt.execute("PRAGMA journal_mode=WAL");
            try (ResultSet rs = stmt.executeQuery("PRAGMA foreign_keys")) {
                if (!rs.next() || rs.getInt(1) != 1) {
                    throw new SQLException("SQLite foreign-key enforcement could not be enabled.");
                }
            }
        }
    }

    public synchronized int getSchemaVersion() throws SQLException {
        return schema.readVersion();
    }

    /** Checks that SQLite accepts writes, without leaving a change behind. */
    public synchronized boolean isWritable() {
        try {
            return schema.acceptsWrites();
        } catch (SQLException e) {
            return false;
        }
    }

    // -------------------------------------------------------------------------
    // Job submission
    // -------------------------------------------------------------------------

    @Override
    public synchronized JobSubmissionDecision inspectJobSubmission(String jobId,
                                                                   String requesterTokenHash,
                                                                   String requesterIdentityKey,
                                                                   String requestHash) {
        if (jobId == null || jobId.isBlank()) {
            return JobSubmissionDecision.newSubmission();
        }
        try {
            return jobSubmission.classify(
                    jobId,
                    requesterTokenHash,
                    requesterIdentityKey,
                    requestHash
            );
        } catch (SQLException e) {
            logSqlFailure("inspectJobSubmission", e);
            return JobSubmissionDecision.storageFailure();
        }
    }

    @Override
    public synchronized JobSubmissionDecision commitJobSubmission(String jobId,
                                                                  String taskType,
                                                                  String requesterId,
                                                                  String requesterTokenHash,
                                                                  String requesterIdentityKey,
                                                                  String requestHash,
                                                                  String parameter,
                                                                  Collection<TaskStartupState> tasks) {
        if (requestHash == null || requestHash.isBlank()) {
            LOGGER.error("event=sqlite_operation_failed operation=commitJobSubmission error=missing_request_hash");
            return JobSubmissionDecision.storageFailure();
        }
        try {
            return jobSubmission.commitSubmission(
                    jobId,
                    taskType,
                    requesterId,
                    requesterTokenHash,
                    requesterIdentityKey,
                    requestHash,
                    parameter,
                    tasks
            );
        } catch (SQLException e) {
            logSqlFailure("commitJobSubmission", e);
            return JobSubmissionDecision.storageFailure();
        }
    }

    // -------------------------------------------------------------------------
    // Assignment, lease, result and failure of one task
    // -------------------------------------------------------------------------

    @Override
    public synchronized DurableTransitionOutcome commitTaskAssignment(String taskId,
                                                                      String peerId,
                                                                      long startedAt,
                                                                      String leaseOwnerId,
                                                                      long leaseExpiresAt,
                                                                      int attemptNumber,
                                                                      String assignmentId) {
        AssignmentIdentity assignment;
        try {
            assignment = new AssignmentIdentity(
                    taskId,
                    attemptNumber,
                    assignmentId,
                    peerId,
                    leaseExpiresAt
            );
        } catch (IllegalArgumentException e) {
            LOGGER.warn("event=task_assignment_persistence_rejected task_id={} reason=invalid_assignment_identity error={}",
                    taskId, e.getMessage());
            return DurableTransitionOutcome.STALE_STATE;
        }
        try {
            return taskAssignment.commitAssignment(assignment, startedAt, leaseOwnerId);
        } catch (SQLException e) {
            logSqlFailure("markTaskAssigned", e);
            return DurableTransitionOutcome.STORAGE_FAILURE;
        }
    }

    @Override
    public synchronized TaskAssignmentCommit commitTaskAssignmentAndEnqueueBrokerOutbox(
            String taskId,
            String peerId,
            long startedAt,
            String leaseOwnerId,
            long leaseExpiresAt,
            String assignmentId,
            OutboxMessage messageTemplate) {
        Optional<CommittedTaskAssignment> committed = assignTaskWithMessage(
                taskId,
                peerId,
                startedAt,
                leaseOwnerId,
                leaseExpiresAt,
                assignmentId,
                messageTemplate
        );
        if (committed.isPresent()) {
            return new TaskAssignmentCommit(DurableTransitionOutcome.COMMITTED, committed.get());
        }
        try {
            return taskAssignment.classifyAssignmentWithMessage(
                    taskId,
                    peerId,
                    startedAt,
                    leaseOwnerId,
                    leaseExpiresAt,
                    assignmentId,
                    messageTemplate
            );
        } catch (SQLException | RuntimeException e) {
            logSqlFailure("classifyTaskAssignmentAndOutbox", asSqlException(e));
            return new TaskAssignmentCommit(DurableTransitionOutcome.STORAGE_FAILURE, null);
        }
    }

    private Optional<CommittedTaskAssignment> assignTaskWithMessage(String taskId,
                                                                    String peerId,
                                                                    long startedAt,
                                                                    String leaseOwnerId,
                                                                    long leaseExpiresAt,
                                                                    String assignmentId,
                                                                    OutboxMessage messageTemplate) {
        try {
            return taskAssignment.commitAssignmentWithMessage(
                    taskId,
                    peerId,
                    startedAt,
                    leaseOwnerId,
                    leaseExpiresAt,
                    assignmentId,
                    messageTemplate
            );
        } catch (SQLException e) {
            logSqlFailure("createTaskAssignmentAndEnqueueBrokerOutbox", e);
            return Optional.empty();
        } catch (RuntimeException e) {
            LOGGER.warn("event=task_assignment_persistence_rejected task_id={} reason=invalid_committed_outbox error={}",
                    taskId, e.getMessage());
            return Optional.empty();
        }
    }

    @Override
    public synchronized DurableTransitionOutcome extendTaskLease(String taskId,
                                                                 int attemptNumber,
                                                                 String assignmentId,
                                                                 String assignedPeerId,
                                                                 long leaseExpiresAt) {
        try {
            return taskAssignment.extendLease(
                    taskId,
                    attemptNumber,
                    assignmentId,
                    assignedPeerId,
                    leaseExpiresAt
            );
        } catch (SQLException e) {
            logSqlFailure("extendTaskLease", e);
            return DurableTransitionOutcome.STORAGE_FAILURE;
        }
    }

    @Override
    public synchronized ResultCommitOutcome commitTaskResult(String taskId,
                                                             int attemptNumber,
                                                             String assignmentId,
                                                             String assignedPeerId,
                                                             long completedAt,
                                                             long durationMs,
                                                             Object resultPayload) {
        try {
            return taskResult.commitResult(
                    taskId,
                    attemptNumber,
                    assignmentId,
                    assignedPeerId,
                    completedAt,
                    durationMs,
                    resultPayload
            );
        } catch (SQLException | RuntimeException e) {
            logFailure("commitTaskResult", e);
            return ResultCommitOutcome.STORAGE_FAILURE;
        }
    }

    @Override
    public synchronized DurableTransitionOutcome commitAssignedTaskFailure(String taskId,
                                                                           int attemptNumber,
                                                                           String assignmentId,
                                                                           String assignedPeerId,
                                                                           int retryCount,
                                                                           TaskAttemptOutcome outcome,
                                                                           String failureReason,
                                                                           long finishedAt) {
        try {
            return taskFailure.commitAssignedFailure(
                    taskId,
                    attemptNumber,
                    assignmentId,
                    assignedPeerId,
                    retryCount,
                    outcome,
                    failureReason,
                    finishedAt
            );
        } catch (SQLException | RuntimeException e) {
            logFailure("commitAssignedTaskFailure", e);
            return DurableTransitionOutcome.STORAGE_FAILURE;
        }
    }

    // -------------------------------------------------------------------------
    // End of a job
    // -------------------------------------------------------------------------

    @Override
    public synchronized DurableTransitionOutcome commitJobCompleted(String jobId,
                                                                    Object resultPayload,
                                                                    long completedAt) {
        try {
            return jobCompletion.commitCompleted(jobId, resultPayload, completedAt);
        } catch (SQLException | RuntimeException e) {
            logFailure("commitJobCompleted", e);
            return DurableTransitionOutcome.STORAGE_FAILURE;
        }
    }

    @Override
    public synchronized OutboxCommit commitJobCompletedAndEnqueueBrokerOutbox(String jobId,
                                                                              Object resultPayload,
                                                                              OutboxMessage message) {
        Optional<OutboxRecord> committed = completeJobWithMessage(jobId, resultPayload, message);
        if (committed.isPresent()) {
            return new OutboxCommit(DurableTransitionOutcome.COMMITTED, committed.get());
        }
        try {
            return jobCompletion.classifyCompletedWithMessage(jobId, resultPayload, message);
        } catch (SQLException | RuntimeException e) {
            logSqlFailure("classifyCompletedJobOutbox", asSqlException(e));
            return new OutboxCommit(DurableTransitionOutcome.STORAGE_FAILURE, null);
        }
    }

    private Optional<OutboxRecord> completeJobWithMessage(String jobId,
                                                          Object resultPayload,
                                                          OutboxMessage message) {
        try {
            return jobCompletion.commitCompletedWithMessage(jobId, resultPayload, message);
        } catch (SQLException | RuntimeException e) {
            logSqlFailure("markJobCompletedAndEnqueueBrokerOutbox", asSqlException(e));
            return Optional.empty();
        }
    }

    @Override
    public synchronized DurableTransitionOutcome commitJobFailed(
            String jobId,
            Collection<JobStateStore.TaskFailureUpdate> taskFailures,
            long completedAt) {
        try {
            return jobCompletion.commitFailed(jobId, taskFailures, completedAt);
        } catch (SQLException | RuntimeException e) {
            logFailure("commitJobFailed", e);
            return DurableTransitionOutcome.STORAGE_FAILURE;
        }
    }

    @Override
    public synchronized OutboxCommit commitJobFailedAndEnqueueBrokerOutbox(
            String jobId,
            Collection<BrokerOutboxStore.TaskFailureUpdate> taskFailures,
            OutboxMessage message) {
        Optional<OutboxRecord> committed = failJobWithMessage(jobId, taskFailures, message);
        if (committed.isPresent()) {
            return new OutboxCommit(DurableTransitionOutcome.COMMITTED, committed.get());
        }
        try {
            return jobCompletion.classifyFailedWithMessage(jobId, taskFailures, message);
        } catch (SQLException | RuntimeException e) {
            logSqlFailure("classifyFailedJobOutbox", asSqlException(e));
            return new OutboxCommit(DurableTransitionOutcome.STORAGE_FAILURE, null);
        }
    }

    private Optional<OutboxRecord> failJobWithMessage(String jobId,
                                                      Collection<BrokerOutboxStore.TaskFailureUpdate> taskFailures,
                                                      OutboxMessage message) {
        try {
            return jobCompletion.commitFailedWithMessage(jobId, taskFailures, message);
        } catch (SQLException | RuntimeException e) {
            logSqlFailure("markJobFailedAndEnqueueBrokerOutbox", asSqlException(e));
            return Optional.empty();
        }
    }

    // -------------------------------------------------------------------------
    // Messages that still have to reach RabbitMQ
    // -------------------------------------------------------------------------

    /**
     * Stores a message that belongs to no change of state. The coordinator stores
     * its messages with the change that causes them; this is for tests and
     * measurement programs that need a filled queue.
     */
    public synchronized Optional<OutboxRecord> enqueueBrokerOutbox(OutboxMessage message) {
        try {
            return Optional.of(SqliteTransaction.run(conn, () -> SqliteTransaction.commit(
                    outbox.insert(message, System.currentTimeMillis())
            )));
        } catch (SQLException e) {
            logSqlFailure("enqueueBrokerOutbox", e);
            return Optional.empty();
        }
    }

    /** Returns the messages before a damaged row, so they can still be sent. */
    @Override
    public synchronized List<OutboxRecord> loadPendingBrokerOutbox(int limit) {
        List<OutboxRecord> records = new ArrayList<>();
        try {
            outbox.readPending(limit, records::add);
        } catch (SQLException | RuntimeException e) {
            logSqlFailure("loadPendingBrokerOutbox", asSqlException(e));
        }
        return records;
    }

    @Override
    public synchronized PendingOutboxCount countPendingBrokerOutbox() {
        try {
            return PendingOutboxCount.counted(outbox.countPending());
        } catch (SQLException | RuntimeException e) {
            logSqlFailure("countPendingBrokerOutbox", asSqlException(e));
            return PendingOutboxCount.storageFailure();
        }
    }

    @Override
    public synchronized PendingOutboxMetrics observePendingBrokerOutbox() {
        try {
            return outbox.observePending();
        } catch (SQLException | RuntimeException e) {
            logSqlFailure("observePendingBrokerOutbox", asSqlException(e));
            return PendingOutboxMetrics.storageFailure();
        }
    }

    @Override
    public synchronized boolean markBrokerOutboxPublished(long outboxId, long publishedAt) {
        try {
            return outbox.markPublished(outboxId, publishedAt);
        } catch (SQLException e) {
            logSqlFailure("markBrokerOutboxPublished", e);
            return false;
        }
    }

    @Override
    public synchronized boolean markBrokerOutboxPublishFailed(long outboxId, String error, long attemptedAt) {
        try {
            return outbox.markPublishFailed(outboxId, error, attemptedAt);
        } catch (SQLException e) {
            logSqlFailure("markBrokerOutboxPublishFailed", e);
            return false;
        }
    }

    // -------------------------------------------------------------------------
    // Recovery after a restart
    // -------------------------------------------------------------------------

    @Override
    public synchronized RecoveryLoadResult loadRunningJobsForResume() {
        try {
            return RecoveryLoadResult.loaded(startupRecovery.loadUnfinishedJobs());
        } catch (SQLException e) {
            logSqlFailure("loadRunningJobsForResume", e);
            return RecoveryLoadResult.storageFailure();
        }
    }

    @Override
    public synchronized boolean markRunningJobFailedOnStartup(String jobId, long completedAt) {
        try {
            return startupRecovery.failRunningJob(jobId, completedAt);
        } catch (SQLException e) {
            logSqlFailure("markRunningJobFailedOnStartup", e);
            return false;
        }
    }

    @Override
    public synchronized boolean resetTaskForResume(String taskId, int lastAssignmentAttemptNumber) {
        try {
            return startupRecovery.resetTask(taskId, lastAssignmentAttemptNumber);
        } catch (SQLException e) {
            logSqlFailure("resetTaskForResume", e);
            return false;
        }
    }

    @Override
    public synchronized boolean releaseExpiredTaskLeaseForResume(String taskId,
                                                                 long releasedAt,
                                                                 int lastAssignmentAttemptNumber) {
        try {
            return startupRecovery.releaseExpiredLease(taskId, releasedAt, lastAssignmentAttemptNumber);
        } catch (SQLException e) {
            logSqlFailure("releaseExpiredTaskLeaseForResume", e);
            return false;
        }
    }

    // -------------------------------------------------------------------------
    // Reads. After an error the lists hold the rows that were read before it.
    // -------------------------------------------------------------------------

    @Override
    public synchronized Optional<CompletedJobResultState> loadCompletedJobResult(String jobId) {
        if (jobId == null || jobId.isBlank()) {
            return Optional.empty();
        }
        try {
            return jobs.loadCompletedResult(jobId);
        } catch (SQLException e) {
            logSqlFailure("loadCompletedJobResult", e);
            return Optional.empty();
        }
    }

    @Override
    public synchronized List<TaskAttemptRecord> loadTaskAttempts(String jobId) {
        if (jobId == null || jobId.isBlank()) {
            return List.of();
        }
        List<TaskAttemptRecord> records = new ArrayList<>();
        try {
            attempts.readForJob(jobId, records::add);
        } catch (SQLException e) {
            logSqlFailure("loadTaskAttempts", e);
        }
        return records;
    }

    public synchronized List<JobRecord> getJobHistory() {
        List<JobRecord> records = new ArrayList<>();
        try {
            jobs.readNewestFirst(records::add);
        } catch (SQLException e) {
            logSqlFailure("getJobHistory", e);
        }
        return records;
    }

    public synchronized List<TaskRecord> getTasksForJob(String jobId) {
        List<TaskRecord> records = new ArrayList<>();
        try {
            tasks.readForJob(jobId, records::add);
        } catch (SQLException e) {
            logSqlFailure("getTasksForJob", e);
        }
        return records;
    }

    @Override
    public synchronized List<PeerRegistryRecord> loadPeerRecords() {
        List<PeerRegistryRecord> records = new ArrayList<>();
        try {
            peers.readOldestFirst(records::add);
        } catch (SQLException e) {
            logSqlFailure("loadPeerRecords", e);
        }
        return records;
    }

    @Override
    public synchronized boolean upsertPeerRecord(PeerRegistryRecord record) {
        if (record == null) {
            return false;
        }
        try {
            return peers.upsert(record);
        } catch (SQLException e) {
            logSqlFailure("upsertPeerRecord", e);
            return false;
        }
    }

    // -------------------------------------------------------------------------
    // Cleanup of output files and old history
    // -------------------------------------------------------------------------

    @Override
    public synchronized AttemptOutputClassification classifyAttemptOutput(
            TaskFlowObjectKeys.AttemptOutputIdentity identity
    ) {
        Objects.requireNonNull(identity, "identity");
        try {
            return orphanOutputs.classify(identity);
        } catch (SQLException | RuntimeException e) {
            LOGGER.error(
                    "event=orphan_output_classification_failed object_key={} error={}",
                    identity.key(),
                    e.getMessage(),
                    e
            );
            return AttemptOutputClassification.STORAGE_FAILURE;
        }
    }

    @Override
    public synchronized DeletionFailureBatch loadOrphanOutputDeletionFailures(int limit) {
        int validatedLimit = OrphanOutputStateStore.requireFailureBatchLimit(limit);
        try {
            return DeletionFailureBatch.loaded(orphanOutputs.loadDeletionFailures(validatedLimit));
        } catch (SQLException | RuntimeException e) {
            LOGGER.error(
                    "event=orphan_output_gc_retry_load_failed limit={} error={}",
                    validatedLimit,
                    e.getMessage(),
                    e
            );
            return DeletionFailureBatch.storageFailure();
        }
    }

    @Override
    public synchronized MutationOutcome recordOrphanOutputDeletionFailure(
            String objectKey,
            long failedAt,
            String error
    ) {
        String validatedKey = TaskFlowObjectKeys.requireObjectKey(objectKey);
        try {
            return orphanOutputs.recordDeletionFailure(validatedKey, failedAt, error)
                    ? MutationOutcome.COMMITTED
                    : MutationOutcome.STORAGE_FAILURE;
        } catch (SQLException e) {
            LOGGER.error(
                    "event=orphan_output_gc_failure_record_failed object_key={} error={}",
                    validatedKey,
                    e.getMessage(),
                    e
            );
            return MutationOutcome.STORAGE_FAILURE;
        }
    }

    @Override
    public synchronized MutationOutcome clearOrphanOutputDeletionFailure(String objectKey) {
        String validatedKey = TaskFlowObjectKeys.requireObjectKey(objectKey);
        try {
            return orphanOutputs.clearDeletionFailure(validatedKey)
                    ? MutationOutcome.COMMITTED
                    : MutationOutcome.ALREADY_APPLIED;
        } catch (SQLException e) {
            LOGGER.error(
                    "event=orphan_output_gc_failure_clear_failed object_key={} error={}",
                    validatedKey,
                    e.getMessage(),
                    e
            );
            return MutationOutcome.STORAGE_FAILURE;
        }
    }

    @Override
    public synchronized DeletionResult deleteOldestFinishedJob(long finishedBefore) {
        try {
            return DeletionResult.committed(jobs.deleteOldestFinished(finishedBefore));
        } catch (SQLException e) {
            logSqlFailure("deleteOldestFinishedJob", e);
            return DeletionResult.storageFailure();
        }
    }

    @Override
    public synchronized DeletionResult deleteOldMessages(long olderThan, int limit) {
        int validatedLimit = HistoryRetentionStore.requireMessageBatchLimit(limit);
        try {
            return DeletionResult.committed(outbox.deleteOld(olderThan, validatedLimit));
        } catch (SQLException e) {
            logSqlFailure("deleteOldMessages", e);
            return DeletionResult.storageFailure();
        }
    }

    public void close() {
        try { conn.close(); } catch (SQLException ignored) {}
    }

    // -------------------------------------------------------------------------
    // Log lines
    // -------------------------------------------------------------------------

    private static void logSqlFailure(String operation, SQLException e) {
        LOGGER.warn("event=db_operation_failed operation={} error={}", operation, e.getMessage(), e);
    }

    private static void logFailure(String operation, Exception e) {
        if (e instanceof SQLException sqlException) {
            logSqlFailure(operation, sqlException);
        } else {
            LOGGER.warn(
                    "event=database_operation_failed operation={} error_type={} error={}",
                    operation,
                    e.getClass().getSimpleName(),
                    e.getMessage()
            );
        }
    }

    private static SQLException asSqlException(Exception e) {
        if (e instanceof SQLException sqlException) {
            return sqlException;
        }
        return new SQLException(e.getMessage(), e);
    }

    // -------------------------------------------------------------------------
    // Record types
    // -------------------------------------------------------------------------

    public record JobRecord(
        String jobId,
        String taskType,
        String requesterId,
        String status,
        long submittedAt,
        long completedAt,
        int fileCount
    ) {}

    public record TaskRecord(
        String taskId,
        String jobId,
        String assignedPeerId,
        String status,
        long startedAt,
        long completedAt,
        long durationMs,
        int retryCount,
        String leaseOwnerId,
        long leaseExpiresAt,
        int attemptNumber,
        String assignmentId
    ) {
        public TaskRecord(String taskId,
                          String jobId,
                          String assignedPeerId,
                          String status,
                          long startedAt,
                          long completedAt,
                          long durationMs,
                          int retryCount,
                          String leaseOwnerId,
                          long leaseExpiresAt) {
            this(
                    taskId,
                    jobId,
                    assignedPeerId,
                    status,
                    startedAt,
                    completedAt,
                    durationMs,
                    retryCount,
                    leaseOwnerId,
                    leaseExpiresAt,
                    0,
                    null
            );
        }
    }
}
