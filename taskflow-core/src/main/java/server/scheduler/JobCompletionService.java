package server.scheduler;

import protocol.JobResultMessage;
import protocol.MessageValidationException;
import protocol.MessageValidator;
import server.db.BrokerOutboxStore;
import server.db.JobStateStore;
import server.job.AssignmentIdentity;
import server.job.EmbarrassinglyParallelJob;
import server.job.TaskUnit;
import server.registry.PeerInfo;
import server.registry.PeerRegistry;
import server.runtime.TaskFlowClock;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/** Owns J1/J2 aggregation, result delivery, terminal persistence, and cleanup. */
final class JobCompletionService {
    private static final long RESULT_DELIVERY_RETRY_INTERVAL_MILLIS = 1_000L;
    private static final int MAX_LAST_ERROR_CHARS = 1_000;

    private final SchedulerState state;
    private final PeerRegistry registry;
    private final SchedulerPersistence persistence;
    private final SchedulerOutput output;
    private final SchedulerConfig config;
    private final TaskFlowClock clock;
    private final SchedulerMetrics metrics;
    private final SchedulerOutboxService outbox;
    private final SchedulerEventLog events;
    private final Map<String, PendingJobCompletion> pendingCompletions = new LinkedHashMap<>();
    private final TreeSet<PendingResultRetry> pendingRetryDeadlines = new TreeSet<>();

    JobCompletionService(SchedulerState state,
                         PeerRegistry registry,
                         SchedulerPersistence persistence,
                         SchedulerOutput output,
                         SchedulerConfig config,
                         TaskFlowClock clock,
                         SchedulerMetrics metrics,
                         SchedulerOutboxService outbox,
                         SchedulerEventLog events) {
        this.state = state;
        this.registry = registry;
        this.persistence = persistence;
        this.output = output;
        this.config = config;
        this.clock = clock;
        this.metrics = metrics;
        this.outbox = outbox;
        this.events = events;
    }

    boolean isPending(String jobId) {
        return pendingCompletions.containsKey(jobId);
    }

    JobResultMessage pendingResponse(String jobId) {
        PendingJobCompletion completion = pendingCompletions.get(jobId);
        return completion == null || !completion.durableTerminal
                ? null
                : completion.response;
    }

    void failJob(EmbarrassinglyParallelJob<?, ?> job, String reason) {
        completeJob(job, false, reason);
    }

    /** Fails a recovered job with the error that its failed task left in the database. */
    void failRecoveredJob(EmbarrassinglyParallelJob<?, ?> job) {
        JobStateStore store = persistence.store();
        List<JobStateStore.TaskAttemptRecord> attempts = store == null
                ? List.of()
                : store.loadTaskAttempts(job.getJobId());
        String lastError = attempts.stream()
                .filter(attempt -> attempt.outcome() == JobStateStore.TaskAttemptOutcome.TERMINAL_FAILURE)
                .map(JobStateStore.TaskAttemptRecord::failureReason)
                .findFirst()
                .orElse(null);
        failJob(job, withLastError("Job resumed with one or more terminal failed tasks.", lastError));
    }

    /**
     * Adds an executor's error, so that the requester learns why the task failed.
     * The text comes from a plugin, so it is cut and put on one line.
     */
    static String withLastError(String reason, String lastError) {
        if (lastError == null || lastError.isBlank()) {
            return reason;
        }
        String text = lastError.strip();
        if (text.length() > MAX_LAST_ERROR_CHARS) {
            text = text.substring(0, MAX_LAST_ERROR_CHARS) + "...";
        }
        return reason + " Last error: " + text.replaceAll("[\\s\\p{Cc}]+", " ");
    }

    void completeJob(EmbarrassinglyParallelJob<?, ?> job, boolean success, String reason) {
        Object finalPayload = job.aggregateResultPayload();
        List<Object> compatibilityResults = compatibilityResults(job, finalPayload);
        JobResultMessage result = new JobResultMessage(
                "COORDINATOR",
                clock.now().toString(),
                job.getJobId(),
                job.getTaskType(),
                success,
                finalPayload,
                compatibilityResults,
                success ? null : reason
        );

        PendingJobCompletion completion = pendingCompletions.computeIfAbsent(
                job.getJobId(),
                ignored -> new PendingJobCompletion(job, result, deliverable(result), success, reason)
        );
        tryDeliverJobResult(completion, true);
    }

    /**
     * Returns the message if the transport accepts it. Otherwise the requester gets
     * the reason at once, instead of waiting for a message that can never be sent.
     */
    JobResultMessage deliverable(JobResultMessage result) {
        try {
            MessageValidator.validate(result);
            return result;
        } catch (MessageValidationException e) {
            events.error("job_result_undeliverable", events.fields(
                    "job_id", result.getJobId(),
                    "success", result.isSuccessful(),
                    "error", e.getMessage()
            ));
            String reason = result.isSuccessful()
                    ? "All tasks finished, but the result cannot be sent: " + e.getMessage()
                            + " Submit smaller jobs, or keep the results in object storage."
                    : result.getErrorMessage()
                            + " (The finished results cannot be sent: " + e.getMessage() + ")";
            return new JobResultMessage(
                    result.getNodeId(),
                    result.getTime(),
                    result.getJobId(),
                    result.getTaskType(),
                    false,
                    List.of(),
                    reason
            );
        }
    }

    SchedulerLoop.StageResult retryPendingJobResults(int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }

        long now = clock.nowEpochMillis();
        int processed = 0;
        while (processed < limit
                && !pendingRetryDeadlines.isEmpty()
                && pendingRetryDeadlines.getFirst().dueAtMillis() <= now) {
            PendingResultRetry due = pendingRetryDeadlines.removeFirst();
            processed++;
            PendingJobCompletion completion = pendingCompletions.get(due.jobId());
            if (completion == null || !due.equals(completion.retryDeadline)) {
                continue;
            }
            completion.retryDeadline = null;
            tryDeliverJobResult(completion, false);
        }
        boolean immediateWorkRemaining = !pendingRetryDeadlines.isEmpty()
                && pendingRetryDeadlines.getFirst().dueAtMillis() != Long.MAX_VALUE
                && pendingRetryDeadlines.getFirst().dueAtMillis() <= now;
        return new SchedulerLoop.StageResult(processed, immediateWorkRemaining);
    }

    long millisUntilNextRetry() {
        if (pendingRetryDeadlines.isEmpty()) {
            return Long.MAX_VALUE;
        }
        long now = clock.nowEpochMillis();
        long dueAt = pendingRetryDeadlines.getFirst().dueAtMillis();
        if (dueAt == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        return dueAt <= now ? 0L : dueAt - now;
    }

    private void tryDeliverJobResult(PendingJobCompletion completion, boolean force) {
        long now = clock.nowEpochMillis();
        if (!force
                && completion.retryDeadline != null
                && completion.retryDeadline.dueAtMillis() > now) {
            return;
        }
        clearRetryDeadline(completion);

        if (outbox.available()) {
            completion.attempts++;
            tryDeliverJobResultThroughOutbox(completion);
            scheduleRetryIfPending(completion, now);
            return;
        }

        if (!completion.durableTerminal) {
            JobStateStore.DurableTransitionOutcome outcome = persistTerminalState(completion, now);
            if (!outcome.projectionAllowed()) {
                events.error("job_terminal_persistence_deferred", events.fields(
                        "job_id", completion.job.getJobId(),
                        "success", completion.success,
                        "durable_transition_outcome", outcome
                ));
                scheduleRetryIfPending(completion, now);
                return;
            }
            completion.durableTerminal = true;
            projectTerminalState(completion);
        }

        completion.attempts++;

        try {
            boolean sent = output.sendJobResult(completion.job.getRequesterNodeId(), completion.response);
            if (!sent) {
                events.error("job_result_delivery_deferred", events.fields(
                        "job_id", completion.job.getJobId(),
                        "requester_id", completion.job.getRequesterNodeId(),
                        "attempt", completion.attempts,
                        "reason", "requester_missing"
                ));
                abandonIfResultDeliveryExhausted(completion, "requester_missing");
                scheduleRetryIfPending(completion, now);
                return;
            }
        } catch (Exception e) {
            events.error("job_result_delivery_deferred", events.fields(
                    "job_id", completion.job.getJobId(),
                    "requester_id", completion.job.getRequesterNodeId(),
                    "attempt", completion.attempts,
                    "error", e.getMessage()
            ));
            abandonIfResultDeliveryExhausted(completion, e.getMessage());
            scheduleRetryIfPending(completion, now);
            return;
        }

        finalizeJobCompletion(completion);
    }

    private void tryDeliverJobResultThroughOutbox(PendingJobCompletion completion) {
        BrokerOutboxStore.OutboxCommit outboxCommit = persistJobCompletionOutbox(completion);
        JobStateStore.DurableTransitionOutcome durableOutcome = persistence.record(
                completion.success
                        ? "markJobCompletedAndEnqueueBrokerOutbox"
                        : "markJobFailedAndEnqueueBrokerOutbox",
                completion.job.getJobId(),
                "",
                outboxCommit.outcome()
        );
        if (!durableOutcome.projectionAllowed() || outboxCommit.outboxRecord() == null) {
            events.error("job_result_delivery_deferred", events.fields(
                    "job_id", completion.job.getJobId(),
                    "requester_id", completion.job.getRequesterNodeId(),
                    "attempt", completion.attempts,
                    "reason", "broker_outbox_persistence_failed",
                    "durable_transition_outcome", durableOutcome
            ));
            return;
        }

        projectTerminalState(completion);
        boolean published = outbox.publish(outboxCommit.outboxRecord());
        finalizeJobCompletionAfterOutbox(completion, outboxCommit.outboxRecord(), published);
    }

    private BrokerOutboxStore.OutboxCommit persistJobCompletionOutbox(
            PendingJobCompletion completion) {
        BrokerOutboxStore outboxStore = outbox.store();
        BrokerOutboxPublisher outboxPublisher = outbox.publisher();
        if (outboxStore == null || outboxPublisher == null) {
            return failedOutboxCommit();
        }

        BrokerOutboxStore.OutboxMessage outboxMessage;
        try {
            outboxMessage = outboxPublisher.jobResultOutboxMessage(
                    completion.job.getRequesterNodeId(),
                    completion.response
            );
        } catch (RuntimeException e) {
            events.error("broker_outbox_prepare_failed", events.fields(
                    "job_id", completion.job.getJobId(),
                    "route", "JOB_RESULT",
                    "error", e.getMessage()
            ));
            return failedOutboxCommit();
        }

        if (completion.success) {
            return normalizeOutboxCommit(outboxStore.commitJobCompletedAndEnqueueBrokerOutbox(
                    completion.job.getJobId(),
                    completion.storedPayload(),
                    outboxMessage
            ));
        }
        return normalizeOutboxCommit(outboxStore.commitJobFailedAndEnqueueBrokerOutbox(
                completion.job.getJobId(),
                brokerTaskFailureUpdatesForJobFailure(completion),
                outboxMessage
        ));
    }

    private static BrokerOutboxStore.OutboxCommit normalizeOutboxCommit(
            BrokerOutboxStore.OutboxCommit commit) {
        return commit == null ? failedOutboxCommit() : commit;
    }

    private static BrokerOutboxStore.OutboxCommit failedOutboxCommit() {
        return new BrokerOutboxStore.OutboxCommit(
                JobStateStore.DurableTransitionOutcome.STORAGE_FAILURE,
                null
        );
    }

    private List<BrokerOutboxStore.TaskFailureUpdate> brokerTaskFailureUpdatesForJobFailure(
            PendingJobCompletion completion) {
        return taskFailureUpdatesForJobFailure(completion).stream()
                .map(update -> new BrokerOutboxStore.TaskFailureUpdate(
                        update.taskId(),
                        update.outcome(),
                        update.failureReason(),
                        update.finishedAt()
                ))
                .toList();
    }

    private List<JobStateStore.TaskFailureUpdate> taskFailureUpdatesForJobFailure(
            PendingJobCompletion completion) {
        long failedAt = clock.nowEpochMillis();
        String reason = completion.reason == null || completion.reason.isBlank()
                ? "job_failed"
                : completion.reason;
        List<JobStateStore.TaskFailureUpdate> updates = new ArrayList<>();
        for (TaskUnit<?> task : completion.job.getTasks().values()) {
            if (task.getStatus() == TaskUnit.TaskStatus.COMPLETED
                    || task.getStatus() == TaskUnit.TaskStatus.FAILED) {
                continue;
            }
            updates.add(new JobStateStore.TaskFailureUpdate(
                    task.getTaskId(),
                    JobStateStore.TaskAttemptOutcome.JOB_FAILED,
                    reason,
                    failedAt
            ));
        }
        return updates;
    }

    private void finalizeJobCompletionAfterOutbox(PendingJobCompletion completion,
                                                  BrokerOutboxStore.OutboxRecord outboxRecord,
                                                  boolean published) {
        EmbarrassinglyParallelJob<?, ?> job = completion.job;
        removeCompletion(job.getJobId());

        events.info("job_completed", events.fields(
                "job_id", job.getJobId(),
                "requester_id", job.getRequesterNodeId(),
                "success", completion.success,
                "result_count", completion.result.getResultPayloadList().size(),
                "outbox_id", outboxRecord.outboxId(),
                "outbox_published", published
        ));
        logFailureIfPresent(completion);
    }

    private void abandonIfResultDeliveryExhausted(PendingJobCompletion completion, String reason) {
        if (completion.attempts < config.jobResultMaxDeliveryAttempts()) {
            return;
        }

        EmbarrassinglyParallelJob<?, ?> job = completion.job;
        removeCompletion(job.getJobId());

        events.error("job_result_delivery_abandoned", events.fields(
                "job_id", job.getJobId(),
                "requester_id", job.getRequesterNodeId(),
                "attempts", completion.attempts,
                "success", completion.success,
                "reason", reason == null || reason.isBlank() ? "delivery_failed" : reason
        ));
    }

    private void finalizeJobCompletion(PendingJobCompletion completion) {
        EmbarrassinglyParallelJob<?, ?> job = completion.job;
        removeCompletion(job.getJobId());

        events.info("job_completed", events.fields(
                "job_id", job.getJobId(),
                "requester_id", job.getRequesterNodeId(),
                "success", completion.success,
                "result_count", completion.result.getResultPayloadList().size()
        ));
        logFailureIfPresent(completion);
    }

    private JobStateStore.DurableTransitionOutcome persistTerminalState(
            PendingJobCompletion completion,
            long completedAt) {
        JobStateStore store = persistence.store();
        if (store == null) {
            return JobStateStore.DurableTransitionOutcome.COMMITTED;
        }
        String operation = completion.success ? "commitJobCompleted" : "commitJobFailed";
        JobStateStore.DurableTransitionOutcome outcome = completion.success
                ? store.commitJobCompleted(
                        completion.job.getJobId(),
                        completion.storedPayload(),
                        completedAt
                )
                : store.commitJobFailed(
                        completion.job.getJobId(),
                        taskFailureUpdatesForJobFailure(completion),
                        completedAt
                );
        return persistence.record(operation, completion.job.getJobId(), "", outcome);
    }

    private void projectTerminalState(PendingJobCompletion completion) {
        if (completion.terminalProjectionApplied) {
            return;
        }
        if (!completion.success) {
            for (TaskUnit<?> task : completion.job.getTasks().values()) {
                AssignmentIdentity closedIdentity = task.getAssignmentIdentity().orElse(null);
                java.util.Optional<String> releasedPeer =
                        task.projectCommittedJobFailure();
                releasedPeer.ifPresent(peerId -> {
                    if (closedIdentity == null) {
                        throw new IllegalStateException(
                                "Assigned task is missing capacity reservation identity: "
                                        + task.getTaskId()
                        );
                    }
                    registry.releaseTaskCapacity(
                            CapacityReservations.forAssignment(
                                    completion.job,
                                    task,
                                    closedIdentity
                            ),
                            "JOB_FAILED"
                    );
                    PeerInfo peer = registry.get(peerId);
                    if (peer != null) {
                        registry.updateMetricsSnapshot(peerId);
                    }
                });
                state.indexTerminalTask(task, closedIdentity);
            }
        }
        completion.terminalProjectionApplied = true;
        metrics.recordJobTerminal(completion.success);
    }

    private void removeCompletion(String jobId) {
        PendingJobCompletion completion = pendingCompletions.get(jobId);
        if (completion != null) {
            clearRetryDeadline(completion);
        }
        state.removeJob(jobId);
        pendingCompletions.remove(jobId);
        metrics.setActiveJobs(state.activeJobCount());
        metrics.setActiveTasks(state.activeTaskCount());
    }

    private void scheduleRetryIfPending(PendingJobCompletion completion, long attemptedAtMillis) {
        if (pendingCompletions.get(completion.job.getJobId()) != completion) {
            return;
        }
        long dueAt = attemptedAtMillis >= Long.MAX_VALUE - RESULT_DELIVERY_RETRY_INTERVAL_MILLIS
                ? Long.MAX_VALUE
                : attemptedAtMillis + RESULT_DELIVERY_RETRY_INTERVAL_MILLIS;
        clearRetryDeadline(completion);
        completion.retryDeadline = new PendingResultRetry(
                dueAt,
                completion.job.getJobId()
        );
        pendingRetryDeadlines.add(completion.retryDeadline);
    }

    private void clearRetryDeadline(PendingJobCompletion completion) {
        if (completion.retryDeadline != null) {
            pendingRetryDeadlines.remove(completion.retryDeadline);
            completion.retryDeadline = null;
        }
    }

    private void logFailureIfPresent(PendingJobCompletion completion) {
        if (!completion.success && completion.reason != null && !completion.reason.isBlank()) {
            events.error("job_failed", events.fields(
                    "job_id", completion.job.getJobId(),
                    "failed_tasks", completion.job.getFailedCount(),
                    "reason", completion.reason
            ));
        }
    }

    private static List<Object> compatibilityResults(EmbarrassinglyParallelJob<?, ?> job,
                                                     Object finalPayload) {
        if (finalPayload instanceof List<?> list) {
            return list.stream().map(Object.class::cast).toList();
        }
        return job.aggregateAndSendResult();
    }

    private static final class PendingJobCompletion {
        private final EmbarrassinglyParallelJob<?, ?> job;
        private final JobResultMessage result;
        /** The message for the requester: the result, or the reason why it cannot be sent. */
        private final JobResultMessage response;
        private final boolean success;
        private final String reason;
        private int attempts;
        private boolean durableTerminal;
        private boolean terminalProjectionApplied;
        private PendingResultRetry retryDeadline;

        private PendingJobCompletion(EmbarrassinglyParallelJob<?, ?> job,
                                     JobResultMessage result,
                                     JobResultMessage response,
                                     boolean success,
                                     String reason) {
            this.job = job;
            this.result = result;
            this.response = response;
            this.success = success;
            this.reason = reason;
        }

        /**
         * A list that cannot be sent is not copied into the job row, because it can be
         * larger than SQLite allows. The task rows keep every result.
         */
        private Object storedPayload() {
            Object payload = result.getResultPayload();
            return response != result && payload instanceof List<?> ? null : payload;
        }
    }

    private record PendingResultRetry(long dueAtMillis, String jobId)
            implements Comparable<PendingResultRetry> {
        @Override
        public int compareTo(PendingResultRetry other) {
            int dueOrder = Long.compare(dueAtMillis, other.dueAtMillis);
            return dueOrder != 0 ? dueOrder : jobId.compareTo(other.jobId);
        }
    }
}
