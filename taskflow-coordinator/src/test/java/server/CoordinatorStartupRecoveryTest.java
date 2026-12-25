package server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import protocol.RequesterTokens;
import server.db.DatabaseManager;
import server.db.JobStateStore;
import server.job.AssignmentIdentity;
import server.job.EmbarrassinglyParallelJob;
import server.job.TaskUnit;
import server.runtime.TaskFlowClock;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CoordinatorStartupRecoveryTest {
    private static final String TOKEN_HASH = RequesterTokens.hashToken("resume-token");
    private static final String IDENTITY_KEY = "resume-public-key";
    private static final String ASSIGNMENT_ID = "550e8400-e29b-41d4-a716-446655440000";

    @TempDir
    Path tempDir;

    @Test
    void resumesRunningJobsWithPersistedPendingPayloads() {
        ResumeStore store = new ResumeStore(List.of(new JobStateStore.ResumableJobState(
                "job-resume",
                "RABBITMQ_TEST_TASK",
                "requester-1",
                TOKEN_HASH,
                IDENTITY_KEY,
                "",
                List.of(new JobStateStore.ResumableTaskState(
                        "task-job-resume-0",
                        "PENDING",
                        "payload",
                        null,
                        2
                ))
        )));

        CoordinatorStartupRecovery.RecoveryResult result = CoordinatorStartupRecovery.recoverPersistedJobs(
                store,
                new FixedClock(123L),
                () -> ASSIGNMENT_ID
        );

        assertTrue(result.successful());
        assertEquals(1, result.resumedJobs().size());
        assertEquals(TOKEN_HASH, result.requesterTokenHashes().get("job-resume"));
        assertEquals(IDENTITY_KEY, result.requesterIdentityKeys().get("job-resume"));
        assertEquals(0, result.failedJobs());
        assertEquals(List.of("task-job-resume-0"), store.resetTasks());
        assertEquals(List.of(), store.releasedLeases());

        EmbarrassinglyParallelJob<?, ?> job = result.resumedJobs().getFirst();
        TaskUnit<?> task = job.getTasks().get("task-job-resume-0");
        assertEquals(TaskUnit.TaskStatus.PENDING, task.getStatus());
        assertEquals(2, task.getRetryCount());
        assertEquals(123L, task.getPendingSinceMillis());
        assertTrue(task.markAssigned("peer-recovered", 123L));
        assertEquals(ASSIGNMENT_ID, task.getAssignmentIdentity().orElseThrow().assignmentId());
    }

    @Test
    void preservesAssignedTasksWithUnexpiredLeasesOnResume() {
        ResumeStore store = new ResumeStore(List.of(new JobStateStore.ResumableJobState(
                "job-assigned-lease",
                "RABBITMQ_TEST_TASK",
                "requester-1",
                TOKEN_HASH,
                "",
                "",
                List.of(new JobStateStore.ResumableTaskState(
                        "task-job-assigned-lease-0",
                        "ASSIGNED",
                        "payload",
                        null,
                        1,
                        "peer-1",
                        100L,
                        "COORDINATOR_old",
                        500L,
                        3,
                        ASSIGNMENT_ID
                ))
        )));

        CoordinatorStartupRecovery.RecoveryResult result =
                CoordinatorStartupRecovery.recoverPersistedJobs(store, 250L);

        assertTrue(result.successful());
        assertEquals(1, result.resumedJobs().size());
        assertEquals(List.of(), store.resetTasks());
        assertEquals(List.of(), store.releasedLeases());

        TaskUnit<?> task = result.resumedJobs().getFirst().getTasks().get("task-job-assigned-lease-0");
        assertEquals(TaskUnit.TaskStatus.ASSIGNED, task.getStatus());
        assertEquals("peer-1", task.getAssignedPeerId());
        assertEquals(100L, task.getStartTime());
        assertEquals("COORDINATOR_old", task.getLeaseOwnerId());
        assertEquals(500L, task.getLeaseExpiresAtMillis());
        assertEquals(1, task.getRetryCount());
        AssignmentIdentity identity = task.getAssignmentIdentity().orElseThrow();
        assertEquals(3, identity.attemptNumber());
        assertEquals(ASSIGNMENT_ID, identity.assignmentId());
        assertEquals("peer-1", identity.workerId());
    }

    @Test
    void releasesExpiredAssignedLeasesOnResume() {
        ResumeStore store = new ResumeStore(List.of(new JobStateStore.ResumableJobState(
                "job-expired-lease",
                "RABBITMQ_TEST_TASK",
                "requester-1",
                TOKEN_HASH,
                "",
                "",
                List.of(new JobStateStore.ResumableTaskState(
                        "task-job-expired-lease-0",
                        "ASSIGNED",
                        "payload",
                        null,
                        3,
                        "peer-1",
                        100L,
                        "COORDINATOR_old",
                        200L,
                        4,
                        ASSIGNMENT_ID
                ))
        )));

        CoordinatorStartupRecovery.RecoveryResult result =
                CoordinatorStartupRecovery.recoverPersistedJobs(store, 250L);

        assertTrue(result.successful());
        assertEquals(1, result.resumedJobs().size());
        assertEquals(List.of("task-job-expired-lease-0:250"), store.releasedLeases());

        TaskUnit<?> task = result.resumedJobs().getFirst().getTasks().get("task-job-expired-lease-0");
        assertEquals(TaskUnit.TaskStatus.PENDING, task.getStatus());
        assertEquals(3, task.getRetryCount());
        assertEquals(4, task.getAttemptNumber());
        assertTrue(task.getAssignmentIdentity().isEmpty());
    }

    @Test
    void releasesLegacyAssignedTaskWithoutIdentityEvenWhenLeaseIsUnexpired() {
        String taskId = "task-job-legacy-assignment-0";
        ResumeStore store = new ResumeStore(List.of(new JobStateStore.ResumableJobState(
                "job-legacy-assignment",
                "RABBITMQ_TEST_TASK",
                "requester-1",
                TOKEN_HASH,
                "",
                "",
                List.of(new JobStateStore.ResumableTaskState(
                        taskId,
                        "ASSIGNED",
                        "payload",
                        null,
                        0,
                        "peer-legacy",
                        100L,
                        "COORDINATOR_old",
                        900L
                ))
        )));

        CoordinatorStartupRecovery.RecoveryResult result =
                CoordinatorStartupRecovery.recoverPersistedJobs(store, 250L);

        assertTrue(result.successful());
        assertEquals(List.of(taskId), store.resetTasks());
        assertEquals(List.of(), store.releasedLeases());
        TaskUnit<?> task = result.resumedJobs().getFirst().getTasks().get(taskId);
        assertEquals(TaskUnit.TaskStatus.PENDING, task.getStatus());
        assertEquals(0, task.getAttemptNumber());
        assertTrue(task.getAssignmentIdentity().isEmpty());
    }

    @Test
    void releasesAssignedTaskWithIncompleteLeaseMetadata() {
        String taskId = "task-job-incomplete-lease-0";
        ResumeStore store = new ResumeStore(List.of(new JobStateStore.ResumableJobState(
                "job-incomplete-lease",
                "RABBITMQ_TEST_TASK",
                "requester-1",
                TOKEN_HASH,
                "",
                "",
                List.of(new JobStateStore.ResumableTaskState(
                        taskId,
                        "ASSIGNED",
                        "payload",
                        null,
                        0,
                        "peer-legacy",
                        100L,
                        "",
                        900L,
                        2,
                        ASSIGNMENT_ID
                ))
        )));

        CoordinatorStartupRecovery.RecoveryResult result =
                CoordinatorStartupRecovery.recoverPersistedJobs(store, 250L);

        assertTrue(result.successful());
        assertEquals(List.of(taskId), store.resetTasks());
        assertEquals(List.of(), store.releasedLeases());
        TaskUnit<?> task = result.resumedJobs().getFirst().getTasks().get(taskId);
        assertEquals(TaskUnit.TaskStatus.PENDING, task.getStatus());
        assertEquals(2, task.getAttemptNumber());
    }

    @Test
    void version9AssignedTaskIsMigratedAndReleasedDuringStartupRecovery() throws Exception {
        Path dbPath = tempDir.resolve("taskflow-v9-legacy-assignment.db");
        String jobId = "job-v9-legacy-assignment";
        String taskId = "task-job-v9-legacy-assignment-0";
        try (DatabaseManager current = new DatabaseManager(dbPath.toString())) {
            submitJob(current, jobId, taskId);
            assertEquals(JobStateStore.DurableTransitionOutcome.COMMITTED, current.commitTaskAssignment(
                    taskId,
                    "peer-legacy",
                    100L,
                    "COORDINATOR_old",
                    900L,
                    1,
                    ASSIGNMENT_ID
            ));
        }
        downgradeAssignmentIdentitySchemaToVersion9(dbPath);

        try (DatabaseManager migrated = new DatabaseManager(dbPath.toString())) {
            JobStateStore.ResumableTaskState beforeRecovery =
                    loadedJobs(migrated).getFirst().tasks().getFirst();
            assertEquals("ASSIGNED", beforeRecovery.status());
            assertEquals(0, beforeRecovery.attemptNumber());
            assertNull(beforeRecovery.assignmentId());

            CoordinatorStartupRecovery.RecoveryResult result =
                    CoordinatorStartupRecovery.recoverPersistedJobs(migrated, 250L);

            assertTrue(result.successful());
            TaskUnit<?> restored = result.resumedJobs().getFirst().getTasks().get(taskId);
            assertEquals(TaskUnit.TaskStatus.PENDING, restored.getStatus());
            assertEquals(1, restored.getAttemptNumber());
            assertTrue(restored.getAssignmentIdentity().isEmpty());

            DatabaseManager.TaskRecord persisted = migrated.getTasksForJob(jobId).getFirst();
            assertEquals("PENDING", persisted.status());
            assertEquals(1, persisted.attemptNumber());
            assertNull(persisted.assignmentId());
            JobStateStore.TaskAttemptRecord releasedAttempt = migrated.loadTaskAttempts(jobId).getFirst();
            assertEquals(JobStateStore.TaskAttemptOutcome.RETRY_SCHEDULED, releasedAttempt.outcome());
            assertEquals("coordinator_restart", releasedAttempt.failureReason());
        }
    }

    @Test
    void continuesAssignmentAttemptNumberAcrossCoordinatorRecovery() {
        String jobId = "job-attempt-recovery";
        String taskId = "task-job-attempt-recovery-0";
        ResumeStore store = new ResumeStore(
                List.of(new JobStateStore.ResumableJobState(
                        jobId,
                        "RABBITMQ_TEST_TASK",
                        "requester-1",
                        TOKEN_HASH,
                        "",
                        "",
                        List.of(new JobStateStore.ResumableTaskState(
                                taskId,
                                "PENDING",
                                "payload",
                                null,
                                1
                        ))
                )),
                List.of(new JobStateStore.TaskAttemptRecord(
                        jobId,
                        taskId,
                        7,
                        "peer-old",
                        100L,
                        200L,
                        100L,
                        JobStateStore.TaskAttemptOutcome.RETRY_SCHEDULED,
                        "processor_failure"
                ))
        );

        CoordinatorStartupRecovery.RecoveryResult result =
                CoordinatorStartupRecovery.recoverPersistedJobs(store, 300L);

        assertTrue(result.successful());
        TaskUnit<?> task = result.resumedJobs().getFirst().getTasks().get(taskId);
        assertEquals(7, task.getAttemptNumber());
        assertEquals(1, task.getRetryCount());

        assertTrue(task.markAssigned("peer-new", 400L, "COORDINATOR_new", 900L));
        assertEquals(8, task.getAttemptNumber());
        assertEquals(8, task.getAssignmentIdentity().orElseThrow().attemptNumber());
        assertEquals(1, task.getRetryCount());
    }

    @Test
    void sqliteRestartRecoveryReconstructsCommittedRetryProjectionAndGeneration() throws Exception {
        Path dbPath = tempDir.resolve("taskflow-generation-restart.db");
        String jobId = "job-generation-restart";
        String taskId = "task-job-generation-restart-0";

        try (DatabaseManager db = new DatabaseManager(dbPath.toString())) {
            submitJob(db, jobId, taskId);
            assertEquals(JobStateStore.DurableTransitionOutcome.COMMITTED, db.commitTaskAssignment(
                    taskId,
                    "peer-old",
                    100L,
                    "COORDINATOR_old",
                    200L,
                    7,
                    ASSIGNMENT_ID
            ));
            assertEquals(
                    JobStateStore.DurableTransitionOutcome.COMMITTED,
                    db.commitAssignedTaskFailure(
                            taskId,
                            7,
                            ASSIGNMENT_ID,
                            "peer-old",
                            1,
                            JobStateStore.TaskAttemptOutcome.RETRY_SCHEDULED,
                            "processor_failure",
                            175L
                    )
            );
        }

        AssignmentIdentity replacement;
        try (DatabaseManager reopened = new DatabaseManager(dbPath.toString())) {
            JobStateStore.ResumableTaskState persisted =
                    loadedJobs(reopened).getFirst().tasks().getFirst();
            assertEquals("PENDING", persisted.status());
            assertEquals(7, persisted.attemptNumber());
            assertEquals(1, persisted.retryCount());
            assertNull(persisted.assignmentId());
            assertEquals("", persisted.leaseOwnerId());
            assertEquals(0L, persisted.leaseExpiresAt());

            CoordinatorStartupRecovery.RecoveryResult recovered =
                    CoordinatorStartupRecovery.recoverPersistedJobs(reopened, 300L);
            assertTrue(recovered.successful());
            TaskUnit<?> task = recovered.resumedJobs().getFirst().getTasks().get(taskId);
            assertEquals(TaskUnit.TaskStatus.PENDING, task.getStatus());
            assertEquals(7, task.getAttemptNumber());
            assertEquals(1, task.getRetryCount());
            assertTrue(task.getAssignmentIdentity().isEmpty());
            assertEquals("", task.getLeaseOwnerId());
            assertEquals(0L, task.getLeaseExpiresAtMillis());

            assertTrue(task.markAssigned("peer-new", 400L, "COORDINATOR_new", 900L));
            replacement = task.getAssignmentIdentity().orElseThrow();
            assertEquals(8, replacement.attemptNumber());
            assertEquals(JobStateStore.DurableTransitionOutcome.COMMITTED, reopened.commitTaskAssignment(
                    taskId,
                    replacement.workerId(),
                    400L,
                    "COORDINATOR_new",
                    replacement.leaseExpiresAtEpochMillis(),
                    replacement.attemptNumber(),
                    replacement.assignmentId()
            ));
        }

        try (DatabaseManager reopenedAgain = new DatabaseManager(dbPath.toString())) {
            CoordinatorStartupRecovery.RecoveryResult recoveredAgain =
                    CoordinatorStartupRecovery.recoverPersistedJobs(reopenedAgain, 500L);
            assertTrue(recoveredAgain.successful());
            TaskUnit<?> task = recoveredAgain.resumedJobs().getFirst().getTasks().get(taskId);
            assertEquals(8, task.getAttemptNumber());
            assertEquals(replacement, task.getAssignmentIdentity().orElseThrow());
        }
    }

    @Test
    void restoresCompletedTaskResultsForRunningJobs() {
        ResumeStore store = new ResumeStore(List.of(new JobStateStore.ResumableJobState(
                "job-completed-before-final-result",
                "RABBITMQ_TEST_TASK",
                "requester-1",
                TOKEN_HASH,
                "",
                "",
                List.of(new JobStateStore.ResumableTaskState(
                        "task-job-completed-before-final-result-0",
                        "COMPLETED",
                        "payload",
                        "result",
                        0
                ))
        )));

        CoordinatorStartupRecovery.RecoveryResult result =
                CoordinatorStartupRecovery.recoverPersistedJobs(store, 456L);

        assertTrue(result.successful());
        EmbarrassinglyParallelJob<?, ?> job = result.resumedJobs().getFirst();
        assertTrue(job.isJobComplete());
        assertEquals(List.of("result"), job.aggregateAndSendResult());
        assertEquals(0, store.failedJobs().size());
    }

    @Test
    void marksRunningJobsFailedWhenPayloadsCannotBeRestored() {
        ResumeStore store = new ResumeStore(List.of(new JobStateStore.ResumableJobState(
                "job-missing-payload",
                "RABBITMQ_TEST_TASK",
                "requester-1",
                TOKEN_HASH,
                "",
                "",
                List.of(new JobStateStore.ResumableTaskState(
                        "task-job-missing-payload-0",
                        "PENDING",
                        null,
                        null,
                        0
                ))
        )));

        CoordinatorStartupRecovery.RecoveryResult result =
                CoordinatorStartupRecovery.recoverPersistedJobs(store, 789L);

        assertTrue(result.successful());
        assertEquals(0, result.resumedJobs().size());
        assertEquals(1, result.failedJobs());
        assertEquals(List.of("job-missing-payload:789"), store.failedJobs());
    }

    @Test
    void marksRunningJobsFailedWhenRequesterTokenHashIsMissing() {
        ResumeStore store = new ResumeStore(List.of(new JobStateStore.ResumableJobState(
                "job-missing-token",
                "RABBITMQ_TEST_TASK",
                "requester-1",
                "",
                "",
                "",
                List.of(new JobStateStore.ResumableTaskState(
                        "task-job-missing-token-0",
                        "PENDING",
                        "payload",
                        null,
                        0
                ))
        )));

        CoordinatorStartupRecovery.RecoveryResult result =
                CoordinatorStartupRecovery.recoverPersistedJobs(store, 987L);

        assertTrue(result.successful());
        assertEquals(0, result.resumedJobs().size());
        assertTrue(result.requesterTokenHashes().isEmpty());
        assertTrue(result.requesterIdentityKeys().isEmpty());
        assertEquals(1, result.failedJobs());
        assertEquals(List.of("job-missing-token:987"), store.failedJobs());
    }

    @Test
    void storageFailureIsNotSuccessfulEmptyRecovery() {
        ResumeStore store = new ResumeStore(
                JobStateStore.RecoveryLoadResult.storageFailure(),
                List.of()
        );

        CoordinatorStartupRecovery.RecoveryResult result =
                CoordinatorStartupRecovery.recoverPersistedJobs(store, 123L);

        assertFalse(result.successful());
        assertEquals(List.of(), result.resumedJobs());
        assertEquals(Map.of(), result.requesterTokenHashes());
        assertEquals(Map.of(), result.requesterIdentityKeys());
        assertEquals(0, result.failedJobs());
        assertEquals(List.of(), store.resetTasks());
        assertEquals(List.of(), store.releasedLeases());
        assertEquals(List.of(), store.failedJobs());
    }

    private static void submitJob(DatabaseManager db, String jobId, String taskId) {
        assertEquals(JobStateStore.JobSubmissionOutcome.COMMITTED, db.commitJobSubmission(
                jobId,
                "RABBITMQ_TEST_TASK",
                "requester-1",
                TOKEN_HASH,
                "",
                "v1:" + jobId,
                "",
                List.of(new JobStateStore.TaskStartupState(taskId, "payload"))
        ).outcome());
    }

    private static List<JobStateStore.ResumableJobState> loadedJobs(JobStateStore store) {
        JobStateStore.RecoveryLoadResult load = store.loadRunningJobsForResume();
        assertTrue(load.loaded());
        return load.jobs();
    }

    private static void downgradeAssignmentIdentitySchemaToVersion9(Path dbPath) throws Exception {
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + dbPath);
             Statement stmt = conn.createStatement()) {
            stmt.execute("ALTER TABLE tasks DROP COLUMN assignment_id");
            stmt.execute("ALTER TABLE tasks DROP COLUMN attempt_number");
            stmt.execute("ALTER TABLE task_attempts DROP COLUMN assignment_id");
            stmt.execute("ALTER TABLE task_attempts DROP COLUMN lease_expires_at");
            stmt.execute("UPDATE schema_version SET version=9, applied_at=100 WHERE id=1");
        }
    }

    private static final class ResumeStore extends RefusingStore {
        private final RecoveryLoadResult recoveryLoad;
        private final List<TaskAttemptRecord> taskAttempts;
        private final List<String> resetTasks = new ArrayList<>();
        private final List<String> releasedLeases = new ArrayList<>();
        private final List<String> failedJobs = new ArrayList<>();

        private ResumeStore(List<ResumableJobState> runningJobs) {
            this(runningJobs, List.of());
        }

        private ResumeStore(List<ResumableJobState> runningJobs,
                            List<TaskAttemptRecord> taskAttempts) {
            this(RecoveryLoadResult.loaded(runningJobs), taskAttempts);
        }

        private ResumeStore(RecoveryLoadResult recoveryLoad,
                            List<TaskAttemptRecord> taskAttempts) {
            this.recoveryLoad = recoveryLoad;
            this.taskAttempts = taskAttempts;
        }

        @Override
        public RecoveryLoadResult loadRunningJobsForResume() {
            return recoveryLoad;
        }

        @Override
        public List<TaskAttemptRecord> loadTaskAttempts(String jobId) {
            return taskAttempts.stream()
                    .filter(attempt -> jobId.equals(attempt.jobId()))
                    .toList();
        }

        @Override
        public boolean resetTaskForResume(String taskId, int lastAssignmentAttemptNumber) {
            resetTasks.add(taskId);
            return true;
        }

        @Override
        public boolean releaseExpiredTaskLeaseForResume(String taskId,
                                                        long releasedAt,
                                                        int lastAssignmentAttemptNumber) {
            releasedLeases.add(taskId + ":" + releasedAt);
            return true;
        }

        @Override
        public boolean markRunningJobFailedOnStartup(String jobId, long completedAt) {
            failedJobs.add(jobId + ":" + completedAt);
            return true;
        }

        private List<String> resetTasks() {
            return List.copyOf(resetTasks);
        }

        private List<String> releasedLeases() {
            return List.copyOf(releasedLeases);
        }

        private List<String> failedJobs() {
            return List.copyOf(failedJobs);
        }
    }

    /**
     * Refuses every operation, so a recovery test that reaches a method its
     * store does not define fails with the name of that method.
     */
    private abstract static class RefusingStore implements JobStateStore {
        @Override
        public JobSubmissionDecision inspectJobSubmission(String jobId,
                                                          String requesterTokenHash,
                                                          String requesterIdentityKey,
                                                          String requestHash) {
            throw new UnsupportedOperationException("inspectJobSubmission");
        }

        @Override
        public JobSubmissionDecision commitJobSubmission(String jobId,
                                                         String taskType,
                                                         String requesterId,
                                                         String requesterTokenHash,
                                                         String requesterIdentityKey,
                                                         String requestHash,
                                                         String parameter,
                                                         Collection<TaskStartupState> tasks) {
            throw new UnsupportedOperationException("commitJobSubmission");
        }

        @Override
        public DurableTransitionOutcome commitTaskAssignment(String taskId,
                                                             String peerId,
                                                             long startedAt,
                                                             String leaseOwnerId,
                                                             long leaseExpiresAt,
                                                             int attemptNumber,
                                                             String assignmentId) {
            throw new UnsupportedOperationException("commitTaskAssignment");
        }

        @Override
        public ResultCommitOutcome commitTaskResult(String taskId,
                                                    int attemptNumber,
                                                    String assignmentId,
                                                    String assignedPeerId,
                                                    long completedAt,
                                                    long durationMs,
                                                    Object resultPayload) {
            throw new UnsupportedOperationException("commitTaskResult");
        }

        @Override
        public DurableTransitionOutcome commitAssignedTaskFailure(String taskId,
                                                                  int attemptNumber,
                                                                  String assignmentId,
                                                                  String assignedPeerId,
                                                                  int retryCount,
                                                                  TaskAttemptOutcome outcome,
                                                                  String failureReason,
                                                                  long finishedAt) {
            throw new UnsupportedOperationException("commitAssignedTaskFailure");
        }

        @Override
        public DurableTransitionOutcome extendTaskLease(String taskId,
                                                        int attemptNumber,
                                                        String assignmentId,
                                                        String assignedPeerId,
                                                        long leaseExpiresAt) {
            throw new UnsupportedOperationException("extendTaskLease");
        }

        @Override
        public DurableTransitionOutcome commitJobCompleted(String jobId,
                                                           Object resultPayload,
                                                           long completedAt) {
            throw new UnsupportedOperationException("commitJobCompleted");
        }

        @Override
        public DurableTransitionOutcome commitJobFailed(String jobId,
                                                        Collection<TaskFailureUpdate> taskFailures,
                                                        long completedAt) {
            throw new UnsupportedOperationException("commitJobFailed");
        }

        @Override
        public RecoveryLoadResult loadRunningJobsForResume() {
            throw new UnsupportedOperationException("loadRunningJobsForResume");
        }

        @Override
        public Optional<CompletedJobResultState> loadCompletedJobResult(String jobId) {
            throw new UnsupportedOperationException("loadCompletedJobResult");
        }

        @Override
        public List<TaskAttemptRecord> loadTaskAttempts(String jobId) {
            throw new UnsupportedOperationException("loadTaskAttempts");
        }

        @Override
        public boolean resetTaskForResume(String taskId, int lastAssignmentAttemptNumber) {
            throw new UnsupportedOperationException("resetTaskForResume");
        }

        @Override
        public boolean releaseExpiredTaskLeaseForResume(String taskId,
                                                        long releasedAt,
                                                        int lastAssignmentAttemptNumber) {
            throw new UnsupportedOperationException("releaseExpiredTaskLeaseForResume");
        }

        @Override
        public boolean markRunningJobFailedOnStartup(String jobId, long completedAt) {
            throw new UnsupportedOperationException("markRunningJobFailedOnStartup");
        }
    }

    private record FixedClock(long epochMillis) implements TaskFlowClock {
        @Override
        public Instant now() {
            return Instant.ofEpochMilli(epochMillis);
        }

        @Override
        public long nowEpochMillis() {
            return epochMillis;
        }
    }
}
