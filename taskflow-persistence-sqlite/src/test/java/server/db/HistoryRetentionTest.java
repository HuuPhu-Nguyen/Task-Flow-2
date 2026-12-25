package server.db;

import objectstore.ObjectReference;
import objectstore.TaskFlowObjectKeys;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import protocol.JobResultMessage;
import server.db.HistoryRetentionStore.DeletionResult;
import server.db.JobStateStore.DurableTransitionOutcome;
import server.db.JobStateStore.JobSubmissionOutcome;
import server.db.JobStateStore.ResultCommitOutcome;
import transport.TransportRoute;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Deleting old history must never touch work that recovery or replay still needs. */
class HistoryRetentionTest {
    private static final long CUTOFF = 1_000L;
    private static final long OLD = 999L;
    private static final long RECENT = 1_000L;

    @TempDir
    Path tempDir;

    private Path dbPath;
    private DatabaseManager db;

    @BeforeEach
    void openDatabase() throws Exception {
        dbPath = tempDir.resolve("history.db");
        db = new DatabaseManager(dbPath.toString());
    }

    @AfterEach
    void closeDatabase() {
        db.close();
    }

    @Test
    void deletesOldCompletedAndFailedJobsWithTheirTasksAndAttempts() throws Exception {
        completeJob("job-completed", OLD);
        failJob("job-failed", OLD);

        assertEquals(DeletionResult.committed(1), db.deleteOldestFinishedJob(CUTOFF));
        assertEquals(DeletionResult.committed(1), db.deleteOldestFinishedJob(CUTOFF));
        assertEquals(DeletionResult.committed(0), db.deleteOldestFinishedJob(CUTOFF));

        assertEquals(0, count("jobs"));
        assertEquals(0, count("tasks"));
        assertEquals(0, count("task_attempts"));
    }

    @Test
    void deletesOneJobAtATimeStartingWithTheOneThatFinishedFirst() {
        completeJob("job-second", 200L);
        completeJob("job-first", 100L);
        completeJob("job-third", 300L);

        assertEquals(DeletionResult.committed(1), db.deleteOldestFinishedJob(CUTOFF));
        assertEquals(List.of("job-second", "job-third"), jobIds());
        assertEquals(DeletionResult.committed(1), db.deleteOldestFinishedJob(CUTOFF));
        assertEquals(List.of("job-third"), jobIds());
    }

    @Test
    void keepsUnfinishedJobsOfAnyAgeAndRecentlyFinishedJobs() {
        String pending = "job-pending";
        String assigned = "job-assigned";
        String finalizing = "job-finalizing";
        submit(pending);
        submit(assigned);
        assign(assigned, 1L);
        submit(finalizing);
        assertEquals(ResultCommitOutcome.COMMITTED,
                commitResult(finalizing, assign(finalizing, 1L), 2L, "result"));
        completeJob("job-recent", RECENT);

        assertEquals(DeletionResult.committed(0), db.deleteOldestFinishedJob(CUTOFF));

        assertEquals(List.of(assigned, finalizing, pending, "job-recent"), jobIds());
        JobStateStore.RecoveryLoadResult recovery = db.loadRunningJobsForResume();
        assertTrue(recovery.loaded());
        assertEquals(3, recovery.jobs().size());
    }

    @Test
    void aRepeatedSubmissionIsRecognizedUntilItsJobIsDeleted() {
        completeJob("job-repeated", OLD);
        assertEquals(JobSubmissionOutcome.REPLAY, submit("job-repeated"));
        assertTrue(db.loadCompletedJobResult("job-repeated").isPresent());

        db.deleteOldestFinishedJob(CUTOFF);

        assertTrue(db.loadCompletedJobResult("job-repeated").isEmpty());
        assertEquals(JobSubmissionOutcome.COMMITTED, submit("job-repeated"));
    }

    @Test
    void aLateResultForADeletedJobIsRefused() {
        String jobId = "job-late-result";
        submit(jobId);
        String assignmentId = assign(jobId, 1L);
        assertEquals(ResultCommitOutcome.COMMITTED, commitResult(jobId, assignmentId, OLD, "result"));
        assertEquals(DurableTransitionOutcome.COMMITTED, db.commitJobCompleted(jobId, "final", OLD));
        db.deleteOldestFinishedJob(CUTOFF);

        assertEquals(ResultCommitOutcome.UNKNOWN_TASK,
                commitResult(jobId, assignmentId, CUTOFF + 1L, "late"));
        assertEquals(0, count("jobs"));
    }

    @Test
    void theResultFileOfADeletedJobCanBeCollected() {
        String jobId = "job-with-file";
        submit(jobId);
        String assignmentId = assign(jobId, 1L);
        TaskFlowObjectKeys.AttemptOutputIdentity file = new TaskFlowObjectKeys.AttemptOutputIdentity(
                jobId, taskId(jobId), 1, assignmentId);
        ObjectReference reference =
                new ObjectReference(file.key(), 1L, "0".repeat(64), "text/plain");
        assertEquals(ResultCommitOutcome.COMMITTED,
                commitResult(jobId, assignmentId, OLD, Map.of("objectReference", reference)));
        assertEquals(DurableTransitionOutcome.COMMITTED, db.commitJobCompleted(jobId, "final", OLD));
        assertEquals(OrphanOutputStateStore.AttemptOutputClassification.AUTHORITATIVE,
                db.classifyAttemptOutput(file));

        db.deleteOldestFinishedJob(CUTOFF);

        assertEquals(OrphanOutputStateStore.AttemptOutputClassification.ORPHAN_CANDIDATE,
                db.classifyAttemptOutput(file));
    }

    @Test
    void deletesOldMessagesInBoundedBatchesWhetherOrNotTheyWereSent() throws Exception {
        long sentLater = enqueue("job-1");
        long sentFirst = enqueue("job-2");
        long neverSent = enqueue("job-3");
        long sentRecently = enqueue("job-4");
        long stillWaiting = enqueue("job-5");
        assertTrue(db.markBrokerOutboxPublished(sentFirst, 100L));
        assertTrue(db.markBrokerOutboxPublished(sentLater, OLD));
        assertTrue(db.markBrokerOutboxPublishFailed(neverSent, "requester has left", 1L));
        assertTrue(db.markBrokerOutboxPublished(sentRecently, RECENT));
        assertTrue(db.markBrokerOutboxPublishFailed(stillWaiting, "broker down", 1L));
        setCreatedAt(OLD, sentLater, sentFirst, neverSent, sentRecently);
        setCreatedAt(RECENT, stillWaiting);

        assertEquals(DeletionResult.committed(2), db.deleteOldMessages(CUTOFF, 2));
        assertEquals(3, outboxIds().size());
        assertEquals(DeletionResult.committed(1), db.deleteOldMessages(CUTOFF, 2));
        assertEquals(DeletionResult.committed(0), db.deleteOldMessages(CUTOFF, 2));

        assertEquals(List.of(sentRecently, stillWaiting), outboxIds());
        assertEquals(List.of(stillWaiting), db.loadPendingBrokerOutbox(10).stream()
                .map(BrokerOutboxStore.OutboxRecord::outboxId)
                .toList());
    }

    @Test
    void aFailedDeletionChangesNothingAndIsReported() throws Exception {
        completeJob("job-kept", OLD);
        long sent = enqueue("job-kept");
        assertTrue(db.markBrokerOutboxPublished(sent, OLD));
        execute("""
                CREATE TRIGGER fail_attempt_deletion BEFORE DELETE ON task_attempts
                BEGIN SELECT RAISE(ABORT, 'injected delete failure'); END
                """);
        execute("""
                CREATE TRIGGER fail_message_deletion BEFORE DELETE ON broker_outbox
                BEGIN SELECT RAISE(ABORT, 'injected delete failure'); END
                """);

        assertEquals(DeletionResult.storageFailure(), db.deleteOldestFinishedJob(CUTOFF));
        assertEquals(DeletionResult.storageFailure(), db.deleteOldMessages(CUTOFF, 10));

        assertEquals(1, count("jobs"));
        assertEquals(1, count("tasks"));
        assertEquals(1, count("task_attempts"));
        assertEquals(List.of(sent), outboxIds());
    }

    @Test
    void messageBatchesAreBounded() {
        assertThrows(IllegalArgumentException.class, () -> db.deleteOldMessages(CUTOFF, 0));
        assertThrows(IllegalArgumentException.class, () -> db.deleteOldMessages(
                CUTOFF, HistoryRetentionStore.MAX_MESSAGE_BATCH_SIZE + 1));
    }

    @Test
    void migratesSchemaVersion14WithoutChangingStoredHistory() throws Exception {
        completeJob("job-v14", OLD);
        assertTrue(db.markBrokerOutboxPublished(enqueue("job-v14"), OLD));
        db.close();
        execute("DROP INDEX idx_jobs_finished");
        execute("DROP INDEX idx_broker_outbox_published");
        execute("UPDATE schema_version SET version=14 WHERE id=1");

        db = new DatabaseManager(dbPath.toString());

        assertEquals(15, db.getSchemaVersion());
        assertEquals(List.of("job-v14"), jobIds());
        assertEquals(1, outboxIds().size());
        assertTrue(queryPlan("SELECT job_id FROM jobs WHERE status IN ('COMPLETED', 'FAILED') "
                + "AND completed_at < 5 ORDER BY completed_at LIMIT 1").contains("idx_jobs_finished"));
        String messagePlan = queryPlan(BrokerOutboxTable.DELETE_OLD_MESSAGES_SQL.replace("?", "5"));
        assertTrue(messagePlan.contains("idx_broker_outbox_published (published_at<?)"), messagePlan);
        assertTrue(messagePlan.contains("idx_broker_outbox_pending (created_at<?)"), messagePlan);
    }

    private JobSubmissionOutcome submit(String jobId) {
        return db.commitJobSubmission(
                jobId, "TEST_TASK", "requester", "token-hash", "", "v1:request", "",
                List.of(new JobStateStore.TaskStartupState(taskId(jobId), "payload"))
        ).outcome();
    }

    private String assign(String jobId, long startedAt) {
        String assignmentId = UUID.nameUUIDFromBytes(jobId.getBytes()).toString();
        assertEquals(DurableTransitionOutcome.COMMITTED, db.commitTaskAssignment(
                taskId(jobId), "executor", startedAt, "lease", startedAt + 100L, 1, assignmentId));
        return assignmentId;
    }

    private ResultCommitOutcome commitResult(String jobId, String assignmentId, long at, Object result) {
        return db.commitTaskResult(taskId(jobId), 1, assignmentId, "executor", at, 1L, result);
    }

    private void completeJob(String jobId, long finishedAt) {
        assertEquals(JobSubmissionOutcome.COMMITTED, submit(jobId));
        assertEquals(ResultCommitOutcome.COMMITTED,
                commitResult(jobId, assign(jobId, 1L), finishedAt, "result"));
        assertEquals(DurableTransitionOutcome.COMMITTED,
                db.commitJobCompleted(jobId, "final", finishedAt));
    }

    private void failJob(String jobId, long finishedAt) {
        assertEquals(JobSubmissionOutcome.COMMITTED, submit(jobId));
        assign(jobId, 1L);
        assertEquals(DurableTransitionOutcome.COMMITTED, db.commitJobFailed(
                jobId,
                List.of(new JobStateStore.TaskFailureUpdate(
                        taskId(jobId), JobStateStore.TaskAttemptOutcome.JOB_FAILED, "failed", finishedAt)),
                finishedAt));
    }

    private long enqueue(String jobId) {
        return db.enqueueBrokerOutbox(new BrokerOutboxStore.OutboxMessage(
                TransportRoute.JOB_RESULT,
                "requester",
                "COORDINATOR",
                new JobResultMessage("COORDINATOR", "2026-12-22T00:00:00Z", jobId, "TEST_TASK",
                        false, List.of(), "failed")
        )).orElseThrow().outboxId();
    }

    private void setCreatedAt(long createdAt, long... ids) throws Exception {
        for (long id : ids) {
            execute("UPDATE broker_outbox SET created_at=" + createdAt + " WHERE outbox_id=" + id);
        }
    }

    private static String taskId(String jobId) {
        return "task-" + jobId;
    }

    private List<String> jobIds() {
        return db.getJobHistory().stream().map(DatabaseManager.JobRecord::jobId).sorted().toList();
    }

    private List<Long> outboxIds() {
        List<Long> ids = new ArrayList<>();
        query("SELECT outbox_id FROM broker_outbox ORDER BY outbox_id", rows -> ids.add(rows.getLong(1)));
        return ids;
    }

    private int count(String table) {
        int[] rowCount = new int[1];
        query("SELECT COUNT(*) FROM " + table, rows -> rowCount[0] = rows.getInt(1));
        return rowCount[0];
    }

    private String queryPlan(String sql) {
        StringBuilder plan = new StringBuilder();
        query("EXPLAIN QUERY PLAN " + sql, rows -> plan.append(rows.getString("detail")).append('\n'));
        return plan.toString();
    }

    private void query(String sql, RowReader reader) {
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + dbPath);
             Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery(sql)) {
            while (rows.next()) {
                reader.read(rows);
            }
        } catch (java.sql.SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private void execute(String sql) throws Exception {
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + dbPath);
             Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    @FunctionalInterface
    private interface RowReader {
        void read(ResultSet rows) throws java.sql.SQLException;
    }
}
