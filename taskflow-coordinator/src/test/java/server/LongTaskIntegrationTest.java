package server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import protocol.JobResultMessage;
import protocol.JobSubmitMessage;
import protocol.PongMessage;
import protocol.TaskAssignMessage;
import protocol.TaskResultMessage;
import server.db.DatabaseManager;
import server.db.JobStateStore;
import server.model.MessageEnvelope;
import server.registry.InMemoryPeerRegistry;
import server.registry.PeerInfo;
import server.runtime.TaskFlowClock;
import server.runtime.UuidAssignmentIdGenerator;
import server.scheduler.SchedulerConfig;
import server.scheduler.SchedulerOutput;
import server.scheduler.TaskScheduler;

import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A five-minute task with the default limits of 60 and 120 seconds, a real
 * database, and a coordinator that stops in the middle. The clock is simulated.
 */
class LongTaskIntegrationTest {
    private static final long START = 1_767_225_600_000L;
    private static final String TASK_TYPE = "RABBITMQ_TEST_TASK";
    private static final String JOB_ID = "job-long-task";
    private static final String REQUESTER_ID = "requester-long";
    private static final String EXECUTOR_ID = "executor-long";
    private static final String EXECUTOR_INSTANCE_ID = "550e8400-e29b-41d4-a716-446655440099";

    @TempDir
    Path tempDir;

    private final MutableClock clock = new MutableClock(START);
    private long heartbeats;

    @Test
    void longTaskFinishesInItsFirstAttemptAcrossACoordinatorRestart() throws Exception {
        String databasePath = tempDir.resolve("long-task.db").toString();
        TaskAssignMessage assignment;

        try (Coordinator coordinator = new Coordinator(databasePath)) {
            coordinator.mailbox.put(new MessageEnvelope(submission(), REQUESTER_ID));
            assignment = coordinator.output.awaitAssignment();
            assertEquals(START + 120_000L, assignment.getLeaseExpiresAtEpochMillis());

            coordinator.heartbeatAt(70_000L, assignment);
            assertEquals(START + 190_000L, coordinator.database.awaitLease());
            coordinator.heartbeatAt(135_000L, assignment);
            assertEquals(START + 255_000L, coordinator.database.awaitLease());
        }

        clock.set(START + 200_000L);
        try (Coordinator restarted = new Coordinator(databasePath)) {
            restarted.heartbeatAt(255_000L, assignment);
            assertEquals(START + 375_000L, restarted.database.awaitLease());

            clock.set(START + 300_000L);
            restarted.mailbox.put(new MessageEnvelope(successfulResult(assignment), EXECUTOR_ID));
            JobResultMessage result = restarted.output.awaitResult();

            assertTrue(result.isSuccessful());
            assertEquals(List.of("long-result"), result.getResultsByTaskId());
            List<JobStateStore.TaskAttemptRecord> attempts =
                    restarted.database.loadTaskAttempts(JOB_ID);
            assertEquals(1, attempts.size());
            assertEquals(assignment.getAssignmentId(), attempts.getFirst().assignmentId());
            assertEquals(JobStateStore.TaskAttemptOutcome.SUCCEEDED, attempts.getFirst().outcome());
            assertEquals(300_000L, attempts.getFirst().durationMs());
            assertEquals(0L, restarted.scheduler.getMetricsSnapshot().retryCount());
        }
    }

    private static JobSubmitMessage submission() {
        return new JobSubmitMessage(
                REQUESTER_ID,
                Instant.ofEpochMilli(START).toString(),
                JOB_ID,
                TASK_TYPE,
                List.of("payload"),
                "",
                "token-" + JOB_ID
        );
    }

    private static TaskResultMessage successfulResult(TaskAssignMessage assignment) {
        return new TaskResultMessage(
                EXECUTOR_ID,
                Instant.ofEpochMilli(START).toString(),
                assignment.getTaskId(),
                assignment.getJobId(),
                assignment.getAttemptNumber(),
                assignment.getAssignmentId(),
                "long-result",
                true,
                null
        );
    }

    /** One coordinator process: its database, its scheduler, and what it knows about the executor. */
    private final class Coordinator implements AutoCloseable {
        private final BlockingQueue<MessageEnvelope> mailbox = new LinkedBlockingQueue<>();
        private final CapturingOutput output = new CapturingOutput();
        private final PeerInfo executor =
                new PeerInfo(EXECUTOR_ID, SchedulerConfig.defaults(), List.of(TASK_TYPE));
        private final ObservedDatabase database;
        private final TaskScheduler scheduler;
        private final Thread schedulerThread;

        private Coordinator(String databasePath) throws SQLException {
            database = new ObservedDatabase(databasePath);
            CoordinatorStartupRecovery.RecoveryResult recovered =
                    CoordinatorStartupRecovery.recoverPersistedJobs(
                            database,
                            clock,
                            UuidAssignmentIdGenerator.INSTANCE
                    );
            assertTrue(recovered.successful());
            InMemoryPeerRegistry registry = new InMemoryPeerRegistry(database);
            registry.register(EXECUTOR_ID, executor);
            scheduler = new TaskScheduler(
                    mailbox,
                    registry,
                    database,
                    output,
                    SchedulerConfig.defaults(),
                    clock,
                    UuidAssignmentIdGenerator.INSTANCE
            );
            scheduler.restoreJobs(
                    recovered.resumedJobs(),
                    recovered.requesterTokenHashes(),
                    recovered.requesterIdentityKeys()
            );
            schedulerThread = new Thread(scheduler, "long-task-test-scheduler");
            schedulerThread.start();
        }

        /**
         * The executor reports its running task at the given time, and then the
         * scheduler looks at its deadlines. The scheduler thread may read the
         * clock at any moment, so the report comes before the clock moves.
         */
        private void heartbeatAt(long millisSinceStart, TaskAssignMessage running) {
            long receivedAt = START + millisSinceStart;
            heartbeats++;
            assertEquals(
                    PeerInfo.CapacitySnapshotOutcome.ACCEPTED,
                    executor.applyCapacityHeartbeat(
                            new PongMessage(
                                    EXECUTOR_ID,
                                    Instant.ofEpochMilli(receivedAt).toString(),
                                    List.of(TASK_TYPE),
                                    EXECUTOR_INSTANCE_ID,
                                    heartbeats,
                                    1,
                                    0,
                                    Map.of(TASK_TYPE, 1),
                                    List.of(running.getAssignmentId())
                            ),
                            receivedAt
                    )
            );
            clock.set(receivedAt);
            scheduler.requestSchedulingRecheck();
        }

        @Override
        public void close() throws Exception {
            scheduler.requestShutdownAfterDrain();
            schedulerThread.join(5_000L);
            assertFalse(schedulerThread.isAlive(), "The scheduler did not stop.");
            database.close();
        }
    }

    private static final class ObservedDatabase extends DatabaseManager {
        private final BlockingQueue<Long> extendedLeases = new LinkedBlockingQueue<>();

        private ObservedDatabase(String databasePath) throws SQLException {
            super(databasePath);
        }

        @Override
        public synchronized DurableTransitionOutcome extendTaskLease(String taskId,
                                                                      int attemptNumber,
                                                                      String assignmentId,
                                                                      String assignedPeerId,
                                                                      long leaseExpiresAt) {
            DurableTransitionOutcome outcome = super.extendTaskLease(
                    taskId, attemptNumber, assignmentId, assignedPeerId, leaseExpiresAt);
            if (outcome == DurableTransitionOutcome.COMMITTED) {
                extendedLeases.add(leaseExpiresAt);
            }
            return outcome;
        }

        private long awaitLease() throws InterruptedException {
            Long lease = extendedLeases.poll(5, TimeUnit.SECONDS);
            assertNotNull(lease, "The lease was not extended.");
            return lease;
        }
    }

    private static final class CapturingOutput implements SchedulerOutput {
        private final BlockingQueue<TaskAssignMessage> assignments = new LinkedBlockingQueue<>();
        private final BlockingQueue<JobResultMessage> results = new LinkedBlockingQueue<>();

        @Override
        public void sendTask(PeerInfo peer, TaskAssignMessage message) {
            assignments.add(message);
        }

        @Override
        public boolean sendJobResult(String requesterNodeId, JobResultMessage message) {
            results.add(message);
            return true;
        }

        private TaskAssignMessage awaitAssignment() throws InterruptedException {
            TaskAssignMessage assignment = assignments.poll(5, TimeUnit.SECONDS);
            assertNotNull(assignment, "The task was not assigned.");
            return assignment;
        }

        private JobResultMessage awaitResult() throws InterruptedException {
            JobResultMessage result = results.poll(5, TimeUnit.SECONDS);
            assertNotNull(result, "The job did not finish.");
            return result;
        }
    }

    private static final class MutableClock implements TaskFlowClock {
        private volatile long nowMillis;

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
