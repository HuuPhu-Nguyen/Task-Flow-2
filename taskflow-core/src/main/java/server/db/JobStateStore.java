package server.db;

import java.util.List;
import java.util.Collection;
import java.util.Optional;

/**
 * Durable job and task state of one coordinator.
 *
 * <p>Each change of state is decided inside the store's own transaction, and the
 * caller learns what happened. No method has a default body, so a store that
 * leaves out a check does not compile.</p>
 */
public interface JobStateStore {
    /**
     * Typed disposition for a client-supplied job idempotency key.
     */
    enum JobSubmissionOutcome {
        NEW_SUBMISSION,
        COMMITTED,
        REPLAY,
        REQUEST_CONFLICT,
        OWNER_CONFLICT,
        LEGACY_CONFLICT,
        STORAGE_FAILURE
    }

    record JobSubmissionDecision(JobSubmissionOutcome outcome,
                                 String status,
                                 String taskType) {
        public JobSubmissionDecision {
            outcome = outcome == null ? JobSubmissionOutcome.STORAGE_FAILURE : outcome;
            status = status == null ? "" : status;
            taskType = taskType == null ? "" : taskType;
        }

        public static JobSubmissionDecision newSubmission() {
            return new JobSubmissionDecision(JobSubmissionOutcome.NEW_SUBMISSION, "", "");
        }

        public static JobSubmissionDecision committed(String taskType) {
            return new JobSubmissionDecision(JobSubmissionOutcome.COMMITTED, "RUNNING", taskType);
        }

        public static JobSubmissionDecision storageFailure() {
            return new JobSubmissionDecision(JobSubmissionOutcome.STORAGE_FAILURE, "", "");
        }
    }

    /**
     * Typed disposition for correctness-relevant durable transitions other
     * than the specialized successful-result fence below.
     */
    enum DurableTransitionOutcome {
        COMMITTED,
        ALREADY_APPLIED,
        STALE_STATE,
        UNKNOWN_ENTITY,
        STORAGE_FAILURE;

        public boolean projectionAllowed() {
            return this == COMMITTED || this == ALREADY_APPLIED;
        }
    }

    enum TaskAttemptOutcome {
        RUNNING,
        SUCCEEDED,
        RETRY_SCHEDULED,
        TERMINAL_FAILURE,
        DISPATCH_FAILED,
        JOB_FAILED
    }

    /**
     * Authoritative result-commit disposition returned by the state store.
     */
    enum ResultCommitOutcome {
        COMMITTED,
        DUPLICATE_ALREADY_COMPLETED,
        STALE_ASSIGNMENT,
        UNKNOWN_TASK,
        STORAGE_FAILURE
    }

    record TaskStartupState(String taskId, Object payload) {
    }

    record TaskFailureUpdate(String taskId,
                             TaskAttemptOutcome outcome,
                             String failureReason,
                             long finishedAt) {
        public TaskFailureUpdate {
            if (taskId == null || taskId.isBlank()) {
                throw new IllegalArgumentException("taskId is required");
            }
            outcome = outcome == null ? TaskAttemptOutcome.JOB_FAILED : outcome;
            failureReason = failureReason == null ? "" : failureReason;
            finishedAt = Math.max(0L, finishedAt);
        }
    }

    record TaskAttemptRecord(String jobId,
                             String taskId,
                             int attemptNumber,
                             String assignmentId,
                             String peerId,
                             long startedAt,
                             long leaseExpiresAt,
                             long finishedAt,
                             long durationMs,
                             TaskAttemptOutcome outcome,
                             String failureReason) {
        public TaskAttemptRecord(String jobId,
                                 String taskId,
                                 int attemptNumber,
                                 String peerId,
                                 long startedAt,
                                 long finishedAt,
                                 long durationMs,
                                 TaskAttemptOutcome outcome,
                                 String failureReason) {
            this(
                    jobId,
                    taskId,
                    attemptNumber,
                    null,
                    peerId,
                    startedAt,
                    0L,
                    finishedAt,
                    durationMs,
                    outcome,
                    failureReason
            );
        }
    }

    /**
     * Durable task snapshot used for restart hydration. {@code
     * resultPayloadPresent} distinguishes a stored JSON {@code null} result
     * from an absent SQL result value.
     */
    record ResumableTaskState(String taskId,
                              String status,
                              Object payload,
                              Object resultPayload,
                              int retryCount,
                              String assignedPeerId,
                              long startedAt,
                              String leaseOwnerId,
                              long leaseExpiresAt,
                              int attemptNumber,
                              String assignmentId,
                              boolean resultPayloadPresent) {
        public ResumableTaskState(String taskId,
                                  String status,
                                  Object payload,
                                  Object resultPayload,
                                  int retryCount,
                                  String assignedPeerId,
                                  long startedAt,
                                  String leaseOwnerId,
                                  long leaseExpiresAt,
                                  int attemptNumber,
                                  String assignmentId) {
            this(
                    taskId,
                    status,
                    payload,
                    resultPayload,
                    retryCount,
                    assignedPeerId,
                    startedAt,
                    leaseOwnerId,
                    leaseExpiresAt,
                    attemptNumber,
                    assignmentId,
                    resultPayload != null
            );
        }

        public ResumableTaskState(String taskId,
                                  String status,
                                  Object payload,
                                  Object resultPayload,
                                  int retryCount,
                                  String assignedPeerId,
                                  long startedAt,
                                  String leaseOwnerId,
                                  long leaseExpiresAt) {
            this(
                    taskId,
                    status,
                    payload,
                    resultPayload,
                    retryCount,
                    assignedPeerId,
                    startedAt,
                    leaseOwnerId,
                    leaseExpiresAt,
                    0,
                    null,
                    resultPayload != null
            );
        }

        public ResumableTaskState(String taskId,
                                  String status,
                                  Object payload,
                                  Object resultPayload,
                                  int retryCount) {
            this(
                    taskId,
                    status,
                    payload,
                    resultPayload,
                    retryCount,
                    "",
                    0L,
                    "",
                    0L,
                    0,
                    null,
                    resultPayload != null
            );
        }
    }

    record ResumableJobState(String jobId,
                             String taskType,
                             String requesterId,
                             String requesterTokenHash,
                             String requesterIdentityKey,
                             String parameter,
                             List<ResumableTaskState> tasks) {
    }

    /**
     * Separates "the database holds no unfinished jobs" from "the database
     * could not be read".
     */
    enum RecoveryLoadOutcome {
        LOADED,
        STORAGE_FAILURE
    }

    /**
     * All unfinished jobs, or a failure without any jobs. Callers must check
     * {@link #loaded()} or {@link #outcome()} before they use {@link #jobs()}.
     */
    record RecoveryLoadResult(RecoveryLoadOutcome outcome,
                              List<ResumableJobState> jobs) {
        public RecoveryLoadResult {
            outcome = outcome == null ? RecoveryLoadOutcome.STORAGE_FAILURE : outcome;
            jobs = jobs == null ? List.of() : List.copyOf(jobs);
            if (outcome == RecoveryLoadOutcome.STORAGE_FAILURE && !jobs.isEmpty()) {
                throw new IllegalArgumentException("A failed recovery load cannot contain jobs.");
            }
        }

        public static RecoveryLoadResult loaded(List<ResumableJobState> jobs) {
            return new RecoveryLoadResult(RecoveryLoadOutcome.LOADED, jobs);
        }

        public static RecoveryLoadResult storageFailure() {
            return new RecoveryLoadResult(RecoveryLoadOutcome.STORAGE_FAILURE, List.of());
        }

        public boolean loaded() {
            return outcome == RecoveryLoadOutcome.LOADED;
        }
    }

    record CompletedJobResultState(String jobId,
                                   String taskType,
                                   String requesterTokenHash,
                                   String requesterIdentityKey,
                                   Object resultPayload,
                                   List<Object> resultsByTaskId) {
        public CompletedJobResultState(String jobId,
                                       String taskType,
                                       String requesterTokenHash,
                                       String requesterIdentityKey,
                                       List<Object> resultsByTaskId) {
            this(jobId, taskType, requesterTokenHash, requesterIdentityKey, resultsByTaskId, resultsByTaskId);
        }
    }

    /**
     * Classifies an existing idempotency key without mutating durable state.
     * Persistent implementations compare the complete requester-owner tuple
     * before comparing the canonical request hash.
     */
    JobSubmissionDecision inspectJobSubmission(String jobId,
                                               String requesterTokenHash,
                                               String requesterIdentityKey,
                                               String requestHash);

    /**
     * Atomically creates a job and all initial tasks or returns the typed
     * disposition of the already-committed idempotency key.
     */
    JobSubmissionDecision commitJobSubmission(String jobId,
                                              String taskType,
                                              String requesterId,
                                              String requesterTokenHash,
                                              String requesterIdentityKey,
                                              String requestHash,
                                              String parameter,
                                              Collection<TaskStartupState> tasks);

    /**
     * Assigns one pending task to one executor under a new assignment
     * generation and opens its attempt record in the same transaction.
     */
    DurableTransitionOutcome commitTaskAssignment(String taskId,
                                                  String peerId,
                                                  long startedAt,
                                                  String leaseOwnerId,
                                                  long leaseExpiresAt,
                                                  int attemptNumber,
                                                  String assignmentId);

    /**
     * Conditionally commits a successful result for one exact assignment
     * generation. Persistent implementations must make the complete tuple
     * comparison and task transition atomically. When that result completes
     * every task successfully, the same transaction must also persist a
     * replayable job-finalization intent before returning {@link
     * ResultCommitOutcome#COMMITTED}.
     */
    ResultCommitOutcome commitTaskResult(String taskId,
                                         int attemptNumber,
                                         String assignmentId,
                                         String assignedPeerId,
                                         long completedAt,
                                         long durationMs,
                                         Object resultPayload);

    /**
     * Conditionally closes one exact running assignment as retryable or
     * terminal. Implementations with durable assignment identity must fence
     * the write by the complete generation tuple.
     */
    DurableTransitionOutcome commitAssignedTaskFailure(String taskId,
                                                       int attemptNumber,
                                                       String assignmentId,
                                                       String assignedPeerId,
                                                       int retryCount,
                                                       TaskAttemptOutcome outcome,
                                                       String failureReason,
                                                       long finishedAt);

    /**
     * Moves the lease of one exact running assignment to a later time, in the
     * task and in its attempt record. The generation stays the same.
     *
     * @return {@code ALREADY_APPLIED} when the stored lease is not earlier than
     *         the requested one
     */
    DurableTransitionOutcome extendTaskLease(String taskId,
                                             int attemptNumber,
                                             String assignmentId,
                                             String assignedPeerId,
                                             long leaseExpiresAt);

    /**
     * Ends a job as completed and stores its final result with that state.
     */
    DurableTransitionOutcome commitJobCompleted(String jobId,
                                                Object resultPayload,
                                                long completedAt);

    /**
     * Ends a job as failed together with every listed task and its attempt.
     */
    DurableTransitionOutcome commitJobFailed(String jobId,
                                             Collection<TaskFailureUpdate> taskFailures,
                                             long completedAt);

    /**
     * Loads resumable nonterminal jobs. Implementations with a durable
     * finalization state include both ordinary running work and jobs whose
     * committed task results are ready for terminal aggregation. A store that
     * cannot read every job and task returns a storage failure, never a part.
     */
    RecoveryLoadResult loadRunningJobsForResume();

    Optional<CompletedJobResultState> loadCompletedJobResult(String jobId);

    List<TaskAttemptRecord> loadTaskAttempts(String jobId);

    /**
     * Returns an unfinished task to the pending state and closes its running
     * attempt. The stored attempt number becomes at least
     * {@code lastAssignmentAttemptNumber}, so the next assignment is newer than
     * every earlier one.
     */
    boolean resetTaskForResume(String taskId, int lastAssignmentAttemptNumber);

    /**
     * Does the same as {@link #resetTaskForResume(String, int)}, but only for an
     * assigned task whose lease had ended by {@code releasedAt}.
     */
    boolean releaseExpiredTaskLeaseForResume(String taskId,
                                             long releasedAt,
                                             int lastAssignmentAttemptNumber);

    /**
     * Fails one unfinished job that cannot be resumed after a restart, together
     * with its open tasks and running attempts.
     */
    boolean markRunningJobFailedOnStartup(String jobId, long completedAt);
}
