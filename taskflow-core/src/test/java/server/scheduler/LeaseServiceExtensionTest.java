package server.scheduler;

import org.junit.jupiter.api.Test;
import protocol.JobResultMessage;
import protocol.JobSubmitMessage;
import protocol.PongMessage;
import protocol.TaskAssignMessage;
import server.db.JobStateStore;
import server.job.AssignmentIdentity;
import server.job.EmbarrassinglyParallelJob;
import server.job.TaskUnit;
import server.registry.InMemoryPeerRegistry;
import server.registry.PeerInfo;
import server.runtime.TaskFlowClock;
import server.scheduler.transition.TaskStateMachine;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Default limits: 60 s time limit, 120 s lease, 15 min longest run time. */
class LeaseServiceExtensionTest {
    private static final long START = 1_000_000L;
    private static final long LEASE_END = START + 120_000L;
    private static final long LONGEST_END = START + 900_000L;
    private static final String EXECUTOR_ID = "executor-1";
    private static final String INSTANCE_ID = "550e8400-e29b-41d4-a716-446655440004";
    private static final String ASSIGNMENT_ID = "550e8400-e29b-41d4-a716-446655440001";
    private static final String OLDER_ASSIGNMENT_ID = "550e8400-e29b-41d4-a716-446655440000";

    private final MutableClock clock = new MutableClock(START);
    private final SchedulerConfig config = SchedulerConfig.defaults();
    private final SchedulerState state = new SchedulerState(config);
    private final InMemoryPeerRegistry registry = new InMemoryPeerRegistry();
    private final PeerInfo executor =
            new PeerInfo(EXECUTOR_ID, config, List.of(TestTaskPlugin.TASK_TYPE));
    private final SchedulerMetrics metrics = new SchedulerMetrics();
    private final RecordingStore store = new RecordingStore();
    private final LeaseService leases = leaseService();
    private final EmbarrassinglyParallelJob<?, ?> job = assignedJob();
    private final TaskUnit<?> task = job.getTasks().values().iterator().next();

    private long heartbeats;

    @Test
    void reportedTaskKeepsItsAssignmentPastBothLimits() {
        AssignmentIdentity assignment = task.getAssignmentIdentity().orElseThrow();

        for (long runTime = 20_000L; runTime <= 300_000L; runTime += 20_000L) {
            clock.set(START + runTime);
            report(ASSIGNMENT_ID);
            leases.processDueDeadlines(10);

            assertEquals(TaskUnit.TaskStatus.ASSIGNED, task.getStatus());
            assertTrue(task.getLeaseExpiresAtMillis() > clock.nowEpochMillis());
        }

        assertEquals(assignment, task.getAssignmentIdentity().orElseThrow());
        assertEquals(0, task.getRetryCount());
        assertEquals(1, executor.getActiveTasks());
        assertEquals(2, state.workloadSnapshot().deadlineEntries());
        // One write for each time limit that passed, not one for each heartbeat.
        assertEquals(
                List.of(
                        START + 80_000L + 120_000L,
                        START + 140_000L + 120_000L,
                        START + 200_000L + 120_000L,
                        START + 260_000L + 120_000L
                ),
                store.leaseWrites
        );
    }

    @Test
    void silentExecutorLosesItsTaskOneTimeLimitAfterItsLastReport() {
        clock.set(START + 50_000L);
        report(ASSIGNMENT_ID);
        processAt(START + 60_001L);
        assertEquals(TaskUnit.TaskStatus.ASSIGNED, task.getStatus());

        processAt(START + 109_999L);
        assertEquals(TaskUnit.TaskStatus.ASSIGNED, task.getStatus());

        processAt(START + 110_000L);
        assertTimedOutOnce();
    }

    @Test
    void taskThatWasNeverReportedKeepsTheFixedLimit() {
        processAt(START + 60_000L);
        assertEquals(TaskUnit.TaskStatus.ASSIGNED, task.getStatus());

        processAt(START + 60_001L);
        assertTimedOutOnce();
        assertEquals(List.of(), store.leaseWrites);
    }

    @Test
    void reportOfAnOlderAssignmentDoesNotProtectTheCurrentOne() {
        clock.set(START + 50_000L);
        report(OLDER_ASSIGNMENT_ID);

        processAt(START + 60_001L);

        assertTimedOutOnce();
        assertEquals(List.of(), store.leaseWrites);
    }

    @Test
    void reportedTaskEndsAtTheLongestRunTime() {
        for (long time = START + 20_000L; time < LONGEST_END; time += 20_000L) {
            clock.set(time);
            report(ASSIGNMENT_ID);
            leases.processDueDeadlines(10);
        }
        processAt(LONGEST_END - 1L);
        assertEquals(TaskUnit.TaskStatus.ASSIGNED, task.getStatus());
        assertEquals(LONGEST_END, task.getLeaseExpiresAtMillis());

        clock.set(LONGEST_END);
        report(ASSIGNMENT_ID);
        leases.processDueDeadlines(10);

        assertTimedOutOnce();
    }

    @Test
    void failedLeaseWriteIsRepeatedAndDoesNotEndTheTask() {
        clock.set(START + 60_001L);
        report(ASSIGNMENT_ID);
        store.leaseOutcome = JobStateStore.DurableTransitionOutcome.STORAGE_FAILURE;

        leases.processDueDeadlines(10);

        assertEquals(TaskUnit.TaskStatus.ASSIGNED, task.getStatus());
        assertEquals(LEASE_END, task.getLeaseExpiresAtMillis());
        assertTrue(state.hasActiveJob(job.getJobId()));
        assertEquals(500L, leases.millisUntilNextDeadline());

        store.leaseOutcome = JobStateStore.DurableTransitionOutcome.COMMITTED;
        processAt(START + 60_501L);

        assertEquals(START + 180_001L, task.getLeaseExpiresAtMillis());
        assertEquals(List.of(), store.failures);
    }

    @Test
    void assignmentThatTheDatabaseNoLongerHoldsIsNotExtended() {
        clock.set(START + 60_001L);
        report(ASSIGNMENT_ID);
        store.leaseOutcome = JobStateStore.DurableTransitionOutcome.STALE_STATE;

        leases.processDueDeadlines(10);

        assertTimedOutOnce();
        assertEquals(List.of(), store.leaseWrites);
    }

    @Test
    void resultOfAReportedTaskIsNotLateWhenTheStoredLeaseHasPassed() {
        clock.set(START + 100_000L);
        report(ASSIGNMENT_ID);

        assertFalse(leases.expireTaskLeaseIfNeeded(job, task, LEASE_END + 5_000L).handled());
        assertEquals(TaskUnit.TaskStatus.ASSIGNED, task.getStatus());
    }

    @Test
    void resultOfASilentExecutorIsLateWhenTheLeaseHasPassed() {
        clock.set(START + 10_000L);
        report(ASSIGNMENT_ID);

        assertFalse(leases.expireTaskLeaseIfNeeded(job, task, LEASE_END - 1L).handled());
        assertTrue(leases.expireTaskLeaseIfNeeded(job, task, START + 130_000L).handled());
        assertEquals(TaskUnit.TaskStatus.PENDING, task.getStatus());
        assertEquals(List.of("lease_expired"), store.failures);
    }

    private void processAt(long time) {
        clock.set(time);
        leases.processDueDeadlines(10);
    }

    private void assertTimedOutOnce() {
        assertEquals(TaskUnit.TaskStatus.PENDING, task.getStatus());
        assertEquals(1, task.getRetryCount());
        assertEquals(0, executor.getActiveTasks());
        assertEquals(List.of("task_timeout"), store.failures);
        assertEquals(0L, metrics.snapshot().taskLeaseExpirationsTotal());
    }

    private void report(String assignmentId) {
        heartbeats++;
        assertEquals(
                PeerInfo.CapacitySnapshotOutcome.ACCEPTED,
                executor.applyCapacityHeartbeat(
                        new PongMessage(
                                EXECUTOR_ID,
                                clock.now().toString(),
                                List.of(TestTaskPlugin.TASK_TYPE),
                                INSTANCE_ID,
                                heartbeats,
                                4,
                                3,
                                Map.of(TestTaskPlugin.TASK_TYPE, 4),
                                List.of(assignmentId)
                        ),
                        clock.nowEpochMillis()
                )
        );
    }

    private EmbarrassinglyParallelJob<?, ?> assignedJob() {
        JobSubmitMessage message = new JobSubmitMessage(
                "requester-1",
                "2026-07-24T00:00:00Z",
                "job-long",
                TestTaskPlugin.TASK_TYPE,
                List.of("payload"),
                "",
                "token-job-long"
        );
        EmbarrassinglyParallelJob<?, ?> created =
                new TestTaskPlugin().createJob(message, "requester-1");
        created.initializeTasks(message);
        TaskUnit<?> onlyTask = created.getTasks().values().iterator().next();
        AssignmentIdentity assignment = new AssignmentIdentity(
                onlyTask.getTaskId(),
                1,
                ASSIGNMENT_ID,
                EXECUTOR_ID,
                LEASE_END
        );
        onlyTask.markAssigned(assignment, START, "coordinator-1");
        state.addActiveJob(created, "", "");
        registry.register(EXECUTOR_ID, executor);
        registry.reserveTaskCapacity(
                CapacityReservations.forAssignment(created, onlyTask, assignment)
        );
        return created;
    }

    private LeaseService leaseService() {
        SchedulerEventLog events = new SchedulerEventLog(clock, "COORDINATOR_TEST");
        SchedulerPersistence persistence = new SchedulerPersistence(store.asStore(), events);
        SchedulerOutput output = new RejectingOutput();
        JobCompletionService completions = new JobCompletionService(
                state,
                registry,
                persistence,
                output,
                config,
                clock,
                metrics,
                new SchedulerOutboxService(persistence, output, clock, events),
                events
        );
        return new LeaseService(
                state,
                registry,
                config,
                clock,
                new TaskTransitionDecisions(new TaskStateMachine()),
                new AttemptService(state, registry, persistence, metrics),
                completions,
                persistence,
                events
        );
    }

    /** Answers the two writes that the lease rules need and refuses every other call. */
    private static final class RecordingStore {
        private final List<Long> leaseWrites = new ArrayList<>();
        private final List<String> failures = new ArrayList<>();
        private JobStateStore.DurableTransitionOutcome leaseOutcome =
                JobStateStore.DurableTransitionOutcome.COMMITTED;

        private JobStateStore asStore() {
            return (JobStateStore) Proxy.newProxyInstance(
                    JobStateStore.class.getClassLoader(),
                    new Class<?>[]{JobStateStore.class},
                    (proxy, method, arguments) -> switch (method.getName()) {
                        case "extendTaskLease" -> {
                            if (leaseOutcome == JobStateStore.DurableTransitionOutcome.COMMITTED) {
                                leaseWrites.add((Long) arguments[4]);
                            }
                            yield leaseOutcome;
                        }
                        case "commitAssignedTaskFailure" -> {
                            failures.add((String) arguments[6]);
                            yield JobStateStore.DurableTransitionOutcome.COMMITTED;
                        }
                        default -> throw new UnsupportedOperationException(method.getName());
                    }
            );
        }
    }

    private static final class RejectingOutput implements SchedulerOutput {
        @Override
        public void sendTask(PeerInfo peer, TaskAssignMessage message) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean sendJobResult(String requesterNodeId, JobResultMessage message) {
            return false;
        }
    }

    private static final class MutableClock implements TaskFlowClock {
        private long nowMillis;

        private MutableClock(long nowMillis) {
            this.nowMillis = nowMillis;
        }

        @Override
        public Instant now() {
            return Instant.ofEpochMilli(nowMillis);
        }

        @Override
        public long nowEpochMillis() {
            return nowMillis;
        }

        private void set(long newNowMillis) {
            nowMillis = newNowMillis;
        }
    }
}
