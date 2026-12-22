package server.scheduler;

import server.db.JobStateStore;
import server.job.EmbarrassinglyParallelJob;
import server.job.AssignmentIdentity;
import server.job.TaskUnit;
import server.registry.PeerInfo;
import server.registry.PeerRegistry;
import server.runtime.TaskFlowClock;
import server.scheduler.transition.TransitionDecision;

import java.util.LinkedHashMap;
import java.util.Map;

/** Owns timeout, lease-expiry, and participant-unavailability transition rules. */
final class LeaseService {
    private static final long DEADLINE_RECHECK_MILLIS = 500L;

    private final SchedulerState state;
    private final PeerRegistry registry;
    private final SchedulerConfig config;
    private final TaskFlowClock clock;
    private final TaskTransitionDecisions transitions;
    private final AttemptService attempts;
    private final JobCompletionService jobCompletions;
    private final SchedulerPersistence persistence;
    private final SchedulerEventLog events;

    LeaseService(SchedulerState state,
                 PeerRegistry registry,
                 SchedulerConfig config,
                 TaskFlowClock clock,
                 TaskTransitionDecisions transitions,
                 AttemptService attempts,
                 JobCompletionService jobCompletions,
                 SchedulerPersistence persistence,
                 SchedulerEventLog events) {
        this.state = state;
        this.registry = registry;
        this.config = config;
        this.clock = clock;
        this.transitions = transitions;
        this.attempts = attempts;
        this.jobCompletions = jobCompletions;
        this.persistence = persistence;
        this.events = events;
    }

    SchedulerLoop.StageResult processDueDeadlines(int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        long now = clock.nowEpochMillis();
        Map<String, String> jobsToFail = new LinkedHashMap<>();
        int processed = 0;

        while (processed < limit) {
            SchedulerState.DeadlinePoll poll = state.pollNextDueDeadline(now);
            if (!poll.consumed()) {
                break;
            }
            processed++;
            SchedulerState.DeadlineTarget target = poll.target();
            if (target == null || extendReportedAssignment(target, now)) {
                continue;
            }

            if (target.deadline().kind() == SchedulerWorkloadIndex.DeadlineKind.TASK_TIMEOUT) {
                processTimeout(target, now, jobsToFail);
            } else {
                processLeaseExpiry(target, now, jobsToFail);
            }
        }

        failJobs(jobsToFail);
        long nextDeadline = state.nextDeadlineAtMillis();
        return new SchedulerLoop.StageResult(
                processed,
                nextDeadline != Long.MAX_VALUE && nextDeadline <= now
        );
    }

    long millisUntilNextDeadline() {
        long nextDeadline = state.nextDeadlineAtMillis();
        if (nextDeadline == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        long now = clock.nowEpochMillis();
        return nextDeadline <= now ? 0L : nextDeadline - now;
    }

    /**
     * Keeps an assignment that its executor still reports. Both limits then
     * count from the last report and end at the longest allowed run time.
     *
     * @return true when the due deadline needs no other handling in this cycle
     */
    private boolean extendReportedAssignment(SchedulerState.DeadlineTarget target, long now) {
        TaskUnit<?> task = target.task();
        Extension extension = extensionFor(task, now);
        if (extension == null) {
            return false;
        }
        AssignmentIdentity assignment = extension.assignment();
        JobStateStore.DurableTransitionOutcome outcome = persistExtension(task, extension);
        if (outcome == JobStateStore.DurableTransitionOutcome.STORAGE_FAILURE) {
            // The work is still running, so a failed write must not end it.
            rescheduleForLaterCycle(target, now);
            return true;
        }
        if (!outcome.projectionAllowed()) {
            return false;
        }
        task.extendLease(assignment, extension.leaseExpiresAtMillis());
        state.rescheduleCurrentAssignment(
                target,
                extension.timeoutDueAtMillis(),
                extension.leaseExpiresAtMillis()
        );
        events.info("task_lease_extended", events.assignmentTraceFields(
                target.job().getJobId(),
                task.getTaskId(),
                assignment.attemptNumber(),
                assignment.assignmentId(),
                assignment.workerId(),
                "lease_expires_at", extension.leaseExpiresAtMillis(),
                "run_time_ms", now - task.getStartTime()
        ));
        return true;
    }

    /** Returns the later limits of a reported assignment, or null if it has none. */
    private Extension extensionFor(TaskUnit<?> task, long now) {
        AssignmentIdentity assignment = task.getAssignmentIdentity().orElse(null);
        PeerInfo executor = assignment == null ? null : registry.get(assignment.workerId());
        long reportedAt = executor == null
                ? 0L
                : executor.assignmentReportedAtMillis(assignment.assignmentId());
        if (reportedAt <= 0L) {
            return null;
        }
        long latestEnd = plus(task.getStartTime(), config.taskMaxRuntimeMillis());
        long timeoutDueAt = Math.min(latestEnd, plus(reportedAt, config.taskTimeoutMillis()));
        long leaseExpiresAt = Math.min(latestEnd, plus(reportedAt, config.taskLeaseMillis()));
        return timeoutDueAt > now && leaseExpiresAt > now
                ? new Extension(assignment, timeoutDueAt, leaseExpiresAt)
                : null;
    }

    private JobStateStore.DurableTransitionOutcome persistExtension(TaskUnit<?> task,
                                                                    Extension extension) {
        JobStateStore store = persistence.store();
        if (store == null || extension.leaseExpiresAtMillis() <= task.getLeaseExpiresAtMillis()) {
            return JobStateStore.DurableTransitionOutcome.COMMITTED;
        }
        AssignmentIdentity assignment = extension.assignment();
        return persistence.record(
                "extendTaskLease",
                task.getJobId(),
                task.getTaskId(),
                store.extendTaskLease(
                        task.getTaskId(),
                        assignment.attemptNumber(),
                        assignment.assignmentId(),
                        assignment.workerId(),
                        extension.leaseExpiresAtMillis()
                )
        );
    }

    private void processTimeout(SchedulerState.DeadlineTarget target,
                                long now,
                                Map<String, String> jobsToFail) {
        EmbarrassinglyParallelJob<?, ?> job = target.job();
        TaskUnit<?> task = target.task();
        TransitionDecision decision = transitions.taskTimedOut(
                task,
                config.maxTaskRetries(),
                config.taskTimeoutMillis(),
                now
        );
        if (!decision.accepted()) {
            rescheduleForLaterCycle(target, now);
            return;
        }

        AssignmentIdentity assignment = task.getAssignmentIdentity()
                .orElseThrow(() -> new IllegalStateException(
                        "Accepted timeout is missing assignment identity for " + task.getTaskId()
                ));
        String assignedPeerId = task.getAssignedPeerId();
        long startedAt = task.getStartTime();
        AttemptService.FailureResult failure = attempts.closeFailedAttempt(
                task,
                assignedPeerId,
                decision,
                config.maxTaskRetries(),
                "task_timeout",
                now
        );
        if (!failure.handled()) {
            recordDurableFailure(job, failure, jobsToFail);
            rescheduleForLaterCycle(target, now);
            return;
        }
        events.error("task_timeout", events.assignmentTraceFields(
                job.getJobId(),
                task.getTaskId(),
                assignment.attemptNumber(),
                assignment.assignmentId(),
                assignedPeerId,
                "run_time_ms", now - startedAt,
                "retry_count", task.getRetryCount(),
                "terminal_failure", failure.outcome() == TaskUnit.FailureOutcome.TERMINAL_FAILURE
        ));

        recordTerminalOrPersistenceFailure(
                job,
                task,
                failure,
                jobsToFail,
                " exceeded max retries after timeout."
        );
    }

    private void processLeaseExpiry(SchedulerState.DeadlineTarget target,
                                    long now,
                                    Map<String, String> jobsToFail) {
        LeaseExpiryResult result = expireTaskLease(target.job(), target.task(), now);
        if (result.jobFailureReason() != null) {
            jobsToFail.putIfAbsent(target.job().getJobId(), result.jobFailureReason());
        }
        rescheduleForLaterCycle(target, now);
    }

    /**
     * Closes the assignment of an arriving result if its lease has passed. The
     * lease of an assignment that its executor reported in time has not passed.
     */
    LeaseExpiryResult expireTaskLeaseIfNeeded(EmbarrassinglyParallelJob<?, ?> job,
                                               TaskUnit<?> task,
                                               long now) {
        return extensionFor(task, now) == null
                ? expireTaskLease(job, task, now)
                : LeaseExpiryResult.notHandled();
    }

    private LeaseExpiryResult expireTaskLease(EmbarrassinglyParallelJob<?, ?> job,
                                              TaskUnit<?> task,
                                              long now) {
        if (task.getStatus() != TaskUnit.TaskStatus.ASSIGNED
                || task.getAssignmentIdentity().isEmpty()) {
            return LeaseExpiryResult.notHandled();
        }

        TransitionDecision decision = transitions.leaseExpired(task, config.maxTaskRetries(), now);
        if (!decision.accepted()) {
            return LeaseExpiryResult.notHandled();
        }

        AssignmentIdentity assignment = task.getAssignmentIdentity()
                .orElseThrow(() -> new IllegalStateException(
                        "Accepted lease expiry is missing assignment identity for "
                                + task.getTaskId()
                ));
        String assignedPeerId = task.getAssignedPeerId();
        long leaseExpiresAt = task.getLeaseExpiresAtMillis();
        AttemptService.FailureResult failure = attempts.closeFailedAttempt(
                task,
                assignedPeerId,
                decision,
                config.maxTaskRetries(),
                "lease_expired",
                now
        );
        if (!failure.handled()) {
            return LeaseExpiryResult.handled(
                    failure.storageFailed()
                            ? persistence.failureReason(persistence.taskFailureOperation(failure.outcome()))
                            : null
            );
        }
        attempts.recordLeaseExpiration();
        events.error("task_lease_expired", events.assignmentTraceFields(
                job.getJobId(),
                task.getTaskId(),
                assignment.attemptNumber(),
                assignment.assignmentId(),
                assignedPeerId,
                "lease_expires_at", leaseExpiresAt,
                "retry_count", task.getRetryCount(),
                "terminal_failure", failure.outcome() == TaskUnit.FailureOutcome.TERMINAL_FAILURE
        ));

        if (failure.outcome() == TaskUnit.FailureOutcome.TERMINAL_FAILURE) {
            return LeaseExpiryResult.handled(
                    "Task " + task.getTaskId() + " lease expired before completion."
            );
        }
        return LeaseExpiryResult.handled(null);
    }

    void handlePeerUnavailable(String peerId, String reason) {
        if (peerId == null || peerId.isBlank()) {
            return;
        }

        String normalizedReason = reason == null || reason.isBlank() ? "peer_unavailable" : reason;
        Map<String, String> jobsToFail = new LinkedHashMap<>();
        int retryScheduled = 0;
        int terminalFailures = 0;

        for (SchedulerState.AssignmentTarget target : state.currentAssignmentsForWorker(peerId)) {
            EmbarrassinglyParallelJob<?, ?> job = target.job();
            TaskUnit<?> task = target.task();
            AssignmentIdentity assignment = task.getAssignmentIdentity()
                    .orElseThrow(() -> new IllegalStateException(
                            "Unavailable worker target is missing assignment identity for "
                                    + task.getTaskId()
                    ));
            long occurredAt = clock.nowEpochMillis();
            TransitionDecision decision = transitions.workerUnavailable(
                    task,
                    config.maxTaskRetries(),
                    occurredAt
            );
            AttemptService.FailureResult failure = attempts.closeFailedAttempt(
                    task,
                    peerId,
                    decision,
                    config.maxTaskRetries(),
                    normalizedReason,
                    occurredAt
            );
            if (!failure.handled()) {
                recordDurableFailure(job, failure, jobsToFail);
                continue;
            }
            if (failure.outcome() == TaskUnit.FailureOutcome.RETRY_SCHEDULED) {
                retryScheduled++;
            } else {
                terminalFailures++;
            }

            events.error("task_peer_unavailable", events.assignmentTraceFields(
                    job.getJobId(),
                    task.getTaskId(),
                    assignment.attemptNumber(),
                    assignment.assignmentId(),
                    peerId,
                    "retry_count", task.getRetryCount(),
                    "terminal_failure", failure.outcome() == TaskUnit.FailureOutcome.TERMINAL_FAILURE,
                    "reason_code", normalizedReason
            ));
            recordTerminalOrPersistenceFailure(job, task, failure, jobsToFail,
                    " exceeded max retries after peer became unavailable.");
        }

        if (retryScheduled > 0 || terminalFailures > 0) {
            events.info("peer_unavailable_tasks_released", events.fields(
                    "peer_id", peerId,
                    "retry_scheduled", retryScheduled,
                    "terminal_failures", terminalFailures,
                    "reason_code", normalizedReason
            ));
        }
        failJobs(jobsToFail);
    }

    private void recordTerminalOrPersistenceFailure(EmbarrassinglyParallelJob<?, ?> job,
                                                    TaskUnit<?> task,
                                                    AttemptService.FailureResult failure,
                                                    Map<String, String> jobsToFail,
                                                    String terminalSuffix) {
        if (failure.outcome() == TaskUnit.FailureOutcome.TERMINAL_FAILURE) {
            jobsToFail.putIfAbsent(
                    job.getJobId(),
                    "Task " + task.getTaskId() + terminalSuffix
            );
        }
    }

    private void recordDurableFailure(EmbarrassinglyParallelJob<?, ?> job,
                                      AttemptService.FailureResult failure,
                                      Map<String, String> jobsToFail) {
        if (failure.storageFailed()) {
            jobsToFail.putIfAbsent(
                    job.getJobId(),
                    persistence.failureReason(persistence.taskFailureOperation(failure.outcome()))
            );
        }
    }

    private void failJobs(Map<String, String> jobsToFail) {
        for (Map.Entry<String, String> entry : jobsToFail.entrySet()) {
            EmbarrassinglyParallelJob<?, ?> job = state.activeJob(entry.getKey());
            if (job != null) {
                jobCompletions.failJob(job, entry.getValue());
            }
        }
    }

    /** Adds two non-negative times without overflow. */
    private static long plus(long millis, long addedMillis) {
        return millis >= Long.MAX_VALUE - addedMillis
                ? Long.MAX_VALUE
                : millis + addedMillis;
    }

    /** Re-indexes a still-current assignment after a deferred transition. */
    private void rescheduleForLaterCycle(SchedulerState.DeadlineTarget target, long nowMillis) {
        state.rescheduleCurrentDeadline(target, plus(nowMillis, DEADLINE_RECHECK_MILLIS));
    }

    private record Extension(AssignmentIdentity assignment,
                             long timeoutDueAtMillis,
                             long leaseExpiresAtMillis) {
    }

    record LeaseExpiryResult(boolean handled, String jobFailureReason) {
        static LeaseExpiryResult notHandled() {
            return new LeaseExpiryResult(false, null);
        }

        static LeaseExpiryResult handled(String jobFailureReason) {
            return new LeaseExpiryResult(true, jobFailureReason);
        }
    }
}
