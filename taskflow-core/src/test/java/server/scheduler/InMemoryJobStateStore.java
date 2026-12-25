package server.scheduler;

import server.db.JobStateStore;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Job state store for scheduler tests. It keeps every attempt in memory,
 * accepts a result only from the exact running assignment, records each write
 * in order, and can reject a chosen write.
 *
 * <p>It must stay in the test sources: a scheduler that runs for real needs a
 * durable store.</p>
 */
class InMemoryJobStateStore implements JobStateStore {
    private final List<String> events = new ArrayList<>();
    private final Map<String, String> taskJobIds = new HashMap<>();
    private final Map<String, List<TaskAttemptRecord>> attemptsByJobId = new HashMap<>();
    private final Map<String, List<Integer>> attemptPositionsByTaskId = new HashMap<>();
    private final CountDownLatch taskAssigned = new CountDownLatch(1);
    private final CountDownLatch jobCompleted = new CountDownLatch(1);
    private final CountDownLatch jobFailed = new CountDownLatch(1);
    private final Set<String> existingJobIds = new LinkedHashSet<>();
    private final Set<String> failOnceTransitions = new LinkedHashSet<>();
    private final Map<String, Integer> transitionAttempts = new LinkedHashMap<>();
    private final boolean jobStartupPersists;
    private final String failingOperation;
    private CompletedJobResultState completedResult;
    private String lastRequesterIdentityKey = "";
    private Object lastCompletedResultPayload;
    private String lastLeaseOwnerId = "";
    private long lastLeaseExpiresAt;

    InMemoryJobStateStore() {
        this(true);
    }

    InMemoryJobStateStore(boolean jobStartupPersists) {
        this(jobStartupPersists, "");
    }

    InMemoryJobStateStore(boolean jobStartupPersists, String failingOperation) {
        this.jobStartupPersists = jobStartupPersists;
        this.failingOperation = failingOperation == null ? "" : failingOperation;
    }

    @Override
    public synchronized JobSubmissionDecision inspectJobSubmission(String jobId,
                                                                   String requesterTokenHash,
                                                                   String requesterIdentityKey,
                                                                   String requestHash) {
        return existingJobIds.contains(jobId)
                ? new JobSubmissionDecision(JobSubmissionOutcome.LEGACY_CONFLICT, "", "")
                : JobSubmissionDecision.newSubmission();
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
        lastRequesterIdentityKey = requesterIdentityKey == null ? "" : requesterIdentityKey;
        List<String> taskIds = tasks.stream().map(TaskStartupState::taskId).toList();
        events.add("insertJobWithTasks:" + jobId + ":" + taskType + ":" + requesterId + ":"
                + taskIds.size() + ":" + String.join(",", taskIds));
        for (String taskId : taskIds) {
            taskJobIds.put(taskId, jobId);
        }
        if (!jobStartupPersists) {
            return JobSubmissionDecision.storageFailure();
        }
        existingJobIds.add(jobId);
        return JobSubmissionDecision.committed(taskType);
    }

    @Override
    public synchronized DurableTransitionOutcome commitTaskAssignment(String taskId,
                                                                      String peerId,
                                                                      long startedAt,
                                                                      String leaseOwnerId,
                                                                      long leaseExpiresAt,
                                                                      int attemptNumber,
                                                                      String assignmentId) {
        if (failTransitionOnce("commitTaskAssignment")) {
            return DurableTransitionOutcome.STORAGE_FAILURE;
        }
        return recordAssignment(
                taskId,
                peerId,
                startedAt,
                leaseOwnerId,
                leaseExpiresAt,
                attemptNumber,
                assignmentId
        ) ? DurableTransitionOutcome.COMMITTED : DurableTransitionOutcome.STORAGE_FAILURE;
    }

    @Override
    public synchronized ResultCommitOutcome commitTaskResult(String taskId,
                                                             int attemptNumber,
                                                             String assignmentId,
                                                             String assignedPeerId,
                                                             long completedAt,
                                                             long durationMs,
                                                             Object resultPayload) {
        events.add("markTaskCompleted:" + taskId);
        if (!succeeds("markTaskCompleted")) {
            return ResultCommitOutcome.STORAGE_FAILURE;
        }
        if (!taskJobIds.containsKey(taskId)) {
            return ResultCommitOutcome.UNKNOWN_TASK;
        }
        for (int position : attemptPositionsByTaskId.getOrDefault(taskId, List.of())) {
            TaskAttemptRecord attempt = attemptsOf(taskId).get(position);
            if (!sameAssignment(attempt, attemptNumber, assignmentId, assignedPeerId)) {
                continue;
            }
            if (attempt.outcome() == TaskAttemptOutcome.SUCCEEDED) {
                return ResultCommitOutcome.DUPLICATE_ALREADY_COMPLETED;
            }
            if (attempt.outcome() == TaskAttemptOutcome.RUNNING) {
                close(
                        taskId,
                        position,
                        completedAt,
                        Math.max(0L, durationMs),
                        TaskAttemptOutcome.SUCCEEDED,
                        ""
                );
                return ResultCommitOutcome.COMMITTED;
            }
        }
        return ResultCommitOutcome.STALE_ASSIGNMENT;
    }

    @Override
    public synchronized DurableTransitionOutcome commitAssignedTaskFailure(
            String taskId,
            int attemptNumber,
            String assignmentId,
            String assignedPeerId,
            int retryCount,
            TaskAttemptOutcome outcome,
            String failureReason,
            long finishedAt) {
        if (failTransitionOnce("commitAssignedTaskFailure")) {
            return DurableTransitionOutcome.STORAGE_FAILURE;
        }
        if (outcome == TaskAttemptOutcome.TERMINAL_FAILURE) {
            return recordTaskFailed(taskId, outcome, failureReason, finishedAt)
                    ? DurableTransitionOutcome.COMMITTED
                    : DurableTransitionOutcome.STORAGE_FAILURE;
        }
        events.add("markTaskRetried:" + taskId + ":" + retryCount);
        if (!succeeds("markTaskRetried")) {
            return DurableTransitionOutcome.STORAGE_FAILURE;
        }
        closeRunningAttempt(
                taskId,
                finishedAt,
                outcome == null ? TaskAttemptOutcome.RETRY_SCHEDULED : outcome,
                failureReason
        );
        return DurableTransitionOutcome.COMMITTED;
    }

    @Override
    public synchronized DurableTransitionOutcome extendTaskLease(String taskId,
                                                                 int attemptNumber,
                                                                 String assignmentId,
                                                                 String assignedPeerId,
                                                                 long leaseExpiresAt) {
        events.add("extendTaskLease:" + taskId);
        return succeeds("extendTaskLease")
                ? DurableTransitionOutcome.COMMITTED
                : DurableTransitionOutcome.STORAGE_FAILURE;
    }

    @Override
    public synchronized DurableTransitionOutcome commitJobCompleted(String jobId,
                                                                    Object resultPayload,
                                                                    long completedAt) {
        if (failTransitionOnce("commitJobCompleted")) {
            return DurableTransitionOutcome.STORAGE_FAILURE;
        }
        return recordJobCompleted(jobId, resultPayload)
                ? DurableTransitionOutcome.COMMITTED
                : DurableTransitionOutcome.STORAGE_FAILURE;
    }

    @Override
    public synchronized DurableTransitionOutcome commitJobFailed(String jobId,
                                                                 Collection<TaskFailureUpdate> taskFailures,
                                                                 long completedAt) {
        if (failTransitionOnce("commitJobFailed")) {
            return DurableTransitionOutcome.STORAGE_FAILURE;
        }
        for (TaskFailureUpdate failure : taskFailures) {
            if (!recordTaskFailed(
                    failure.taskId(),
                    failure.outcome(),
                    failure.failureReason(),
                    failure.finishedAt()
            )) {
                return DurableTransitionOutcome.STORAGE_FAILURE;
            }
        }
        return recordJobFailed(jobId)
                ? DurableTransitionOutcome.COMMITTED
                : DurableTransitionOutcome.STORAGE_FAILURE;
    }

    @Override
    public synchronized Optional<CompletedJobResultState> loadCompletedJobResult(String jobId) {
        events.add("loadCompletedJobResult:" + jobId);
        return completedResult != null && completedResult.jobId().equals(jobId)
                ? Optional.of(completedResult)
                : Optional.empty();
    }

    @Override
    public synchronized List<TaskAttemptRecord> loadTaskAttempts(String jobId) {
        return List.copyOf(attemptsByJobId.getOrDefault(jobId, List.of()));
    }

    // Nothing is left from an earlier process, so there is never work to resume.

    @Override
    public RecoveryLoadResult loadRunningJobsForResume() {
        return RecoveryLoadResult.loaded(List.of());
    }

    @Override
    public boolean markRunningJobFailedOnStartup(String jobId, long completedAt) {
        return false;
    }

    @Override
    public boolean resetTaskForResume(String taskId, int lastAssignmentAttemptNumber) {
        return false;
    }

    @Override
    public boolean releaseExpiredTaskLeaseForResume(String taskId,
                                                    long releasedAt,
                                                    int lastAssignmentAttemptNumber) {
        return false;
    }

    // Recording helpers, shared with the outbox variant of this store.

    final boolean recordAssignment(String taskId,
                                   String peerId,
                                   long startedAt,
                                   String leaseOwnerId,
                                   long leaseExpiresAt,
                                   int attemptNumber,
                                   String assignmentId) {
        events.add("markTaskAssigned:" + taskId + ":" + peerId);
        boolean committed = succeeds("markTaskAssigned");
        if (committed) {
            lastLeaseOwnerId = leaseOwnerId == null ? "" : leaseOwnerId;
            lastLeaseExpiresAt = leaseExpiresAt;
            String jobId = taskJobIds.getOrDefault(taskId, "");
            List<TaskAttemptRecord> attempts =
                    attemptsByJobId.computeIfAbsent(jobId, ignored -> new ArrayList<>());
            attemptPositionsByTaskId.computeIfAbsent(taskId, ignored -> new ArrayList<>())
                    .add(attempts.size());
            attempts.add(new TaskAttemptRecord(
                    jobId,
                    taskId,
                    attemptNumber,
                    assignmentId,
                    peerId,
                    startedAt,
                    leaseExpiresAt,
                    0L,
                    0L,
                    TaskAttemptOutcome.RUNNING,
                    ""
            ));
        }
        taskAssigned.countDown();
        return committed;
    }

    final boolean recordTaskFailed(String taskId,
                                   TaskAttemptOutcome outcome,
                                   String failureReason,
                                   long finishedAt) {
        events.add("markTaskFailed:" + taskId);
        if (!succeeds("markTaskFailed")) {
            return false;
        }
        closeRunningAttempt(
                taskId,
                finishedAt,
                outcome == null ? TaskAttemptOutcome.TERMINAL_FAILURE : outcome,
                failureReason
        );
        return true;
    }

    final boolean recordJobCompleted(String jobId, Object resultPayload) {
        lastCompletedResultPayload = resultPayload;
        events.add("markJobCompleted:" + jobId);
        if (!succeeds("markJobCompleted")) {
            return false;
        }
        jobCompleted.countDown();
        return true;
    }

    final boolean recordJobFailed(String jobId) {
        events.add("markJobFailed:" + jobId);
        if (!succeeds("markJobFailed")) {
            return false;
        }
        jobFailed.countDown();
        return true;
    }

    private void closeRunningAttempt(String taskId,
                                     long finishedAt,
                                     TaskAttemptOutcome outcome,
                                     String failureReason) {
        for (int position : attemptPositionsByTaskId.getOrDefault(taskId, List.of())) {
            if (attemptsOf(taskId).get(position).outcome() == TaskAttemptOutcome.RUNNING) {
                close(taskId, position, finishedAt, 0L, outcome, failureReason);
                return;
            }
        }
    }

    private void close(String taskId,
                       int position,
                       long finishedAt,
                       long durationMs,
                       TaskAttemptOutcome outcome,
                       String failureReason) {
        TaskAttemptRecord running = attemptsOf(taskId).get(position);
        attemptsOf(taskId).set(position, new TaskAttemptRecord(
                running.jobId(),
                running.taskId(),
                running.attemptNumber(),
                running.assignmentId(),
                running.peerId(),
                running.startedAt(),
                running.leaseExpiresAt(),
                finishedAt,
                durationMs,
                outcome,
                failureReason == null ? "" : failureReason
        ));
    }

    private List<TaskAttemptRecord> attemptsOf(String taskId) {
        return attemptsByJobId.get(taskJobIds.getOrDefault(taskId, ""));
    }

    private static boolean sameAssignment(TaskAttemptRecord attempt,
                                          int attemptNumber,
                                          String assignmentId,
                                          String assignedPeerId) {
        return attempt.attemptNumber() == attemptNumber
                && Objects.equals(attempt.assignmentId(), assignmentId)
                && attempt.peerId().equals(assignedPeerId);
    }

    private boolean failTransitionOnce(String operation) {
        transitionAttempts.merge(operation, 1, Integer::sum);
        notifyAll();
        return failOnceTransitions.remove(operation);
    }

    private boolean succeeds(String operation) {
        return !operation.equals(failingOperation);
    }

    // What the tests arrange and check.

    synchronized void failNextTransition(String operation) {
        failOnceTransitions.add(operation);
    }

    synchronized int transitionAttempts(String operation) {
        return transitionAttempts.getOrDefault(operation, 0);
    }

    synchronized void addExistingJobId(String jobId) {
        existingJobIds.add(jobId);
    }

    synchronized void setCompletedResult(CompletedJobResultState completedResult) {
        this.completedResult = completedResult;
    }

    boolean awaitTaskAssigned() throws InterruptedException {
        return taskAssigned.await(2, TimeUnit.SECONDS);
    }

    boolean awaitJobCompleted() throws InterruptedException {
        return jobCompleted.await(2, TimeUnit.SECONDS);
    }

    boolean awaitJobFailed() throws InterruptedException {
        return jobFailed.await(2, TimeUnit.SECONDS);
    }

    boolean awaitEvent(String expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.nanoTime() < deadline) {
            if (events().contains(expected)) {
                return true;
            }
            Thread.sleep(10);
        }
        return events().contains(expected);
    }

    synchronized List<String> events() {
        return List.copyOf(events);
    }

    /** Counts the submissions that reached the store. */
    long submissionCommits() {
        return events().stream()
                .filter(event -> event.startsWith("insertJobWithTasks:"))
                .count();
    }

    synchronized String lastRequesterIdentityKey() {
        return lastRequesterIdentityKey;
    }

    synchronized Object lastCompletedResultPayload() {
        return lastCompletedResultPayload;
    }

    synchronized String lastLeaseOwnerId() {
        return lastLeaseOwnerId;
    }

    synchronized long lastLeaseExpiresAt() {
        return lastLeaseExpiresAt;
    }
}
