package server.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import protocol.AdmissionRejection;
import protocol.JobResultMessage;
import protocol.JobSubmitMessage;
import protocol.Message;
import protocol.PongMessage;
import protocol.TaskAssignMessage;
import protocol.TaskResultMessage;
import server.db.BrokerOutboxStore;
import server.db.DatabaseManager;
import server.db.JobStateStore;
import server.model.MessageEnvelope;
import server.registry.CapacityMetricsSnapshot;
import server.registry.InMemoryPeerRegistry;
import server.registry.PeerInfo;
import server.scheduler.SchedulerConfig;
import server.scheduler.SchedulerMailbox;
import server.scheduler.SchedulerOutput;
import server.scheduler.TaskScheduler;
import transport.InboundTransportMessage;
import transport.OutboundTransportMessage;
import transport.TransportAcknowledgement;
import transport.TransportRoute;
import transport.rabbitmq.RabbitMqTransport;
import transport.rabbitmq.RabbitMqTransportConfig;
import transport.rabbitmq.RabbitMqRuntimeDefaults;
import transport.rabbitmq.RabbitMqTopology;

import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class RabbitMqCoordinatorLiveIntegrationTest {
    private static final String LIVE_TEST_PROPERTY = "taskflow.rabbitmq.live";
    private static final String LIVE_TEST_ENV = "TASKFLOW_RABBITMQ_LIVE_TEST";

    @TempDir
    Path tempDir;

    @Test
    void completesJobThroughLiveBrokerSchedulerAndPeerRoutes() throws Exception {
        Assumptions.assumeTrue(liveTestEnabled(),
                "Set -D" + LIVE_TEST_PROPERTY + "=true or " + LIVE_TEST_ENV + "=true to run live RabbitMQ tests.");

        String token = "it-" + UUID.randomUUID().toString().replace("-", "");
        String peerId = "peer-" + token;
        String jobId = "job-" + token;
        RabbitMqTransportConfig config = liveConfig(token);
        RabbitMqTopology topology = new RabbitMqTopology(config);

        Thread schedulerThread = null;
        try {
            cleanup(config, topology, peerId);

            try (DatabaseManager db = new DatabaseManager(tempDir.resolve(token + ".db").toString());
                 RabbitMqTransport coordinatorTransport = new RabbitMqTransport(config);
                 RabbitMqTransport peerTransport = new RabbitMqTransport(config)) {
                coordinatorTransport.declareTopology();

                BlockingQueue<MessageEnvelope> schedulerMailbox = new LinkedBlockingQueue<>();
                InMemoryPeerRegistry registry = new InMemoryPeerRegistry();
                CountDownLatch jobResultSendCompleted = new CountDownLatch(1);
                AtomicReference<Throwable> jobResultSendFailure = new AtomicReference<>();
                TaskScheduler scheduler = new TaskScheduler(
                        schedulerMailbox,
                        registry,
                        db,
                        new ObservedSchedulerOutput(
                                new RabbitMqSchedulerOutput(coordinatorTransport),
                                jobResultSendCompleted,
                                jobResultSendFailure
                        ),
                        SchedulerConfig.defaults()
                );
                schedulerThread = new Thread(scheduler, "rabbitmq-coordinator-live-test-scheduler");
                schedulerThread.start();

                CountDownLatch heartbeatRegistered = new CountDownLatch(1);
                AtomicReference<Throwable> heartbeatFailure = new AtomicReference<>();
                coordinatorTransport.subscribe(TransportRoute.HEARTBEAT, delivery -> {
                    assertDelivery(heartbeatRegistered, heartbeatFailure,
                            () -> handleHeartbeat(registry, delivery, heartbeatRegistered));
                });
                coordinatorTransport.subscribe(TransportRoute.JOB_SUBMIT,
                        delivery -> enqueueForScheduler(schedulerMailbox, delivery, null, null));
                CountDownLatch taskResultAcknowledged = new CountDownLatch(1);
                AtomicReference<Throwable> taskResultAckFailure = new AtomicReference<>();
                coordinatorTransport.subscribe(TransportRoute.TASK_RESULT,
                        delivery -> enqueueForScheduler(
                                schedulerMailbox,
                                delivery,
                                taskResultAcknowledged,
                                taskResultAckFailure
                        ));

                CountDownLatch taskAssigned = new CountDownLatch(1);
                AtomicReference<TaskAssignMessage> assignment = new AtomicReference<>();
                AtomicReference<Throwable> assignmentFailure = new AtomicReference<>();
                peerTransport.subscribePeer(TransportRoute.TASK_ASSIGN, peerId, delivery -> {
                    assertDelivery(taskAssigned, assignmentFailure,
                            () -> captureAssignment(peerId, jobId, assignment, delivery));
                });

                CountDownLatch jobCompleted = new CountDownLatch(1);
                AtomicReference<JobResultMessage> jobResult = new AtomicReference<>();
                AtomicReference<Throwable> resultFailure = new AtomicReference<>();
                peerTransport.subscribePeer(TransportRoute.JOB_RESULT, peerId, delivery -> {
                    assertDelivery(jobCompleted, resultFailure,
                            () -> captureJobResult(jobId, jobResult, delivery));
                });

                peerTransport.publish(new OutboundTransportMessage(
                        TransportRoute.HEARTBEAT,
                        peerId,
                        new PongMessage(
                                peerId,
                                Instant.now().toString(),
                                List.of(TestTaskPlugin.TASK_TYPE),
                                "550e8400-e29b-41d4-a716-446655440099",
                                1L,
                                8,
                                8,
                                java.util.Map.of(TestTaskPlugin.TASK_TYPE, 8)
                        )
                ));
                awaitDelivery(heartbeatRegistered, heartbeatFailure, "peer heartbeat registration");

                peerTransport.publish(new OutboundTransportMessage(
                        TransportRoute.JOB_SUBMIT,
                        peerId,
                        new JobSubmitMessage(
                                peerId,
                                Instant.now().toString(),
                                jobId,
                                TestTaskPlugin.TASK_TYPE,
                                List.of("alpha"),
                                "",
                                "token-" + jobId
                        )
                ));

                awaitDelivery(taskAssigned, assignmentFailure, "peer task assignment");
                TaskAssignMessage task = assignment.get();
                peerTransport.publish(new OutboundTransportMessage(
                        TransportRoute.TASK_RESULT,
                        peerId,
                        new TaskResultMessage(
                                peerId,
                                Instant.now().toString(),
                                task.getTaskId(),
                                task.getJobId(),
                                task.getAttemptNumber(),
                                task.getAssignmentId(),
                                "processed-" + task.getPayload(),
                                true,
                                null
                        )
                ));

                awaitDelivery(jobCompleted, resultFailure, "peer job result");
                awaitDelivery(jobResultSendCompleted, jobResultSendFailure, "scheduler job-result send completion");
                awaitDelivery(taskResultAcknowledged, taskResultAckFailure, "scheduler task-result acknowledgement");
                assertEquals(List.of("processed-alpha"), jobResult.get().getResultsByTaskId());
                CapacityMetricsSnapshot capacity = registry.capacityMetricsSnapshot();
                assertEquals(1L, capacity.acceptedSnapshots());
                assertEquals(1L, capacity.reservationsCreated());
                assertEquals(1L, capacity.reservationsReleased());
                assertEquals(0L, capacity.activeReservations());
                assertEquals(0L, capacity.reservedCapacityUnits());
                assertQueueDrained(config, topology.queueName(TransportRoute.JOB_SUBMIT));
                assertQueueDrained(config, topology.queueName(TransportRoute.TASK_RESULT));
            }
        } finally {
            if (schedulerThread != null) {
                schedulerThread.interrupt();
                schedulerThread.join(2_000);
            }
            cleanup(config, topology, peerId);
        }
    }

    @Test
    void submissionFloodPreservesAcceptedResultsAndRecoversAdmissionAgainstLiveBroker()
            throws Exception {
        Assumptions.assumeTrue(liveTestEnabled(),
                "Set -D" + LIVE_TEST_PROPERTY + "=true or " + LIVE_TEST_ENV
                        + "=true to run live RabbitMQ tests.");

        int floodCount = 8;
        String token = "overload-" + UUID.randomUUID().toString().replace("-", "");
        String peerId = "peer-" + token;
        String initialJobId = "job-initial-" + token;
        String finalJobId = "job-final-" + token;
        RabbitMqTransportConfig transportConfig = liveConfig(token);
        RabbitMqTopology topology = new RabbitMqTopology(transportConfig);
        SchedulerConfig schedulerConfig = SchedulerConfig.fromEnvironment(Map.of(
                "TASKFLOW_SCHEDULER_INBOUND_QUEUE_CAPACITY", "1",
                "TASKFLOW_SCHEDULER_MESSAGE_BATCH_SIZE", "1",
                "TASKFLOW_MAX_ACTIVE_JOBS", "1",
                "TASKFLOW_MAX_ACTIVE_TASKS", "1"
        ));

        Thread schedulerThread = null;
        BlockingFirstAssignmentOutput output = null;
        TaskScheduler scheduler = null;
        try {
            cleanup(transportConfig, topology, peerId);

            try (DatabaseManager db = new DatabaseManager(tempDir.resolve(token + ".db").toString());
                 RabbitMqTransport coordinatorTransport =
                         new RabbitMqTransport(transportConfig);
                 RabbitMqTransport peerTransport = new RabbitMqTransport(transportConfig)) {
                coordinatorTransport.declareTopology();
                BlockingQueue<MessageEnvelope> mailbox =
                        SchedulerMailbox.create(schedulerConfig);
                SchedulerMailbox.BrokerIngress brokerIngress =
                        SchedulerMailbox.brokerIngress(mailbox);
                InMemoryPeerRegistry registry = new InMemoryPeerRegistry();
                registry.register(peerId, new PeerInfo(
                        peerId,
                        schedulerConfig,
                        List.of(TestTaskPlugin.TASK_TYPE)
                ));

                output = new BlockingFirstAssignmentOutput(
                        new RabbitMqSchedulerOutput(coordinatorTransport)
                );
                scheduler = new TaskScheduler(
                        mailbox,
                        registry,
                        db,
                        output,
                        schedulerConfig
                );
                TaskScheduler liveScheduler = scheduler;
                schedulerThread = new Thread(
                        scheduler,
                        "rabbitmq-persistent-overload-live-scheduler"
                );
                schedulerThread.start();

                BlockingQueue<TaskAssignMessage> assignments = new LinkedBlockingQueue<>();
                BlockingQueue<JobResultMessage> results = new LinkedBlockingQueue<>();
                AtomicReference<Throwable> peerFailure = new AtomicReference<>();
                peerTransport.subscribePeer(TransportRoute.TASK_ASSIGN, peerId, delivery -> {
                    try {
                        assignments.add(assertInstanceOf(
                                TaskAssignMessage.class,
                                delivery.message()
                        ));
                    } catch (Throwable error) {
                        peerFailure.compareAndSet(null, error);
                    }
                });
                peerTransport.subscribePeer(TransportRoute.JOB_RESULT, peerId, delivery -> {
                    try {
                        results.add(assertInstanceOf(
                                JobResultMessage.class,
                                delivery.message()
                        ));
                    } catch (Throwable error) {
                        peerFailure.compareAndSet(null, error);
                    }
                });

                CountDownLatch firstFloodQueued = new CountDownLatch(1);
                CountDownLatch resultReserved = new CountDownLatch(1);
                AtomicReference<Throwable> ingressFailure = new AtomicReference<>();
                coordinatorTransport.subscribe(TransportRoute.JOB_SUBMIT, 1, delivery -> {
                    try {
                        SchedulerMailbox.BrokerOfferOutcome outcome =
                                brokerIngress.offer(delivery);
                        liveScheduler.refreshMailboxPressure();
                        if (outcome != SchedulerMailbox.BrokerOfferOutcome.QUEUED) {
                            throw new AssertionError(
                                    "Unexpected JOB_SUBMIT ingress outcome: " + outcome
                            );
                        }
                        JobSubmitMessage submit = assertInstanceOf(
                                JobSubmitMessage.class,
                                delivery.message()
                        );
                        if (submit.getJobId().startsWith("job-flood-")) {
                            firstFloodQueued.countDown();
                        }
                    } catch (Throwable error) {
                        ingressFailure.compareAndSet(null, error);
                        firstFloodQueued.countDown();
                    }
                });
                coordinatorTransport.subscribe(TransportRoute.TASK_RESULT, delivery -> {
                    try {
                        SchedulerMailbox.BrokerOfferOutcome outcome =
                                brokerIngress.offer(delivery);
                        liveScheduler.refreshMailboxPressure();
                        if (outcome != SchedulerMailbox.BrokerOfferOutcome.QUEUED) {
                            throw new AssertionError(
                                    "Accepted task result did not enter its reserve: " + outcome
                            );
                        }
                        resultReserved.countDown();
                    } catch (Throwable error) {
                        ingressFailure.compareAndSet(null, error);
                        resultReserved.countDown();
                    }
                });

                peerTransport.publish(new OutboundTransportMessage(
                        TransportRoute.JOB_SUBMIT,
                        peerId,
                        jobSubmission(peerId, initialJobId, List.of("alpha"))
                ));
                TaskAssignMessage initialAssignment = awaitQueue(
                        assignments,
                        peerFailure,
                        "initial assignment before persistent submission pressure"
                );
                assertEquals(initialJobId, initialAssignment.getJobId());
                assertTrue(output.awaitFirstAssignmentPublication(),
                        "Scheduler output did not enter the controlled assignment boundary.");

                for (int index = 0; index < floodCount; index++) {
                    String jobId = "job-flood-" + index + "-" + token;
                    peerTransport.publish(new OutboundTransportMessage(
                            TransportRoute.JOB_SUBMIT,
                            peerId,
                            jobSubmission(peerId, jobId, List.of("alpha"))
                    ));
                }
                awaitDelivery(
                        firstFloodQueued,
                        ingressFailure,
                        "first capacity-one flood submission"
                );

                peerTransport.publish(new OutboundTransportMessage(
                        TransportRoute.TASK_RESULT,
                        peerId,
                        taskResult(
                                peerId,
                                initialAssignment,
                                "initial-completed",
                                true,
                                ""
                        )
                ));
                awaitDelivery(
                        resultReserved,
                        ingressFailure,
                        "accepted result in the dedicated result reserve"
                );
                SchedulerMailbox.DepthSnapshot saturated =
                        SchedulerMailbox.depthSnapshot(mailbox);
                assertEquals(1, saturated.submissionDepth());
                assertEquals(1, saturated.taskResultDepth());

                output.releaseFirstAssignment();

                JobResultMessage initialResult = awaitQueue(
                        results,
                        peerFailure,
                        "initial accepted job result under submission pressure"
                );
                assertEquals(initialJobId, initialResult.getJobId());
                assertTrue(initialResult.isSuccessful());

                TaskAssignMessage floodAssignment = awaitQueue(
                        assignments,
                        peerFailure,
                        "first flood submission accepted after result cleanup"
                );
                assertTrue(floodAssignment.getJobId().startsWith("job-flood-"));

                int typedRejections = 0;
                while (typedRejections < floodCount - 1) {
                    JobResultMessage rejected = awaitQueue(
                            results,
                            peerFailure,
                            "typed overload rejection " + (typedRejections + 1)
                    );
                    AdmissionRejection rejection = rejected.getAdmissionRejection();
                    assertNotNull(rejection);
                    assertEquals(AdmissionRejection.Limit.MAX_ACTIVE_JOBS, rejection.limit());
                    typedRejections++;
                }

                peerTransport.publish(new OutboundTransportMessage(
                        TransportRoute.TASK_RESULT,
                        peerId,
                        taskResult(
                                peerId,
                                floodAssignment,
                                "flood-completed",
                                true,
                                ""
                        )
                ));
                JobResultMessage floodResult = awaitQueue(
                        results,
                        peerFailure,
                        "accepted flood job completion"
                );
                assertEquals(floodAssignment.getJobId(), floodResult.getJobId());
                assertTrue(floodResult.isSuccessful());

                peerTransport.publish(new OutboundTransportMessage(
                        TransportRoute.JOB_SUBMIT,
                        peerId,
                        jobSubmission(peerId, finalJobId, List.of("alpha"))
                ));
                TaskAssignMessage finalAssignment = awaitQueue(
                        assignments,
                        peerFailure,
                        "fresh admission after overload recovery"
                );
                assertEquals(finalJobId, finalAssignment.getJobId());
                assertTrue(schedulerThread.isAlive(),
                        "Admission recovery must not restart the coordinator scheduler.");

                peerTransport.publish(new OutboundTransportMessage(
                        TransportRoute.TASK_RESULT,
                        peerId,
                        taskResult(peerId, finalAssignment, "final-completed", true, "")
                ));
                JobResultMessage finalResult = awaitQueue(
                        results,
                        peerFailure,
                        "final job completion after overload recovery"
                );
                assertEquals(finalJobId, finalResult.getJobId());
                assertTrue(finalResult.isSuccessful());
                assertQueueDrained(
                        transportConfig,
                        topology.queueName(TransportRoute.JOB_SUBMIT)
                );
                assertQueueDrained(
                        transportConfig,
                        topology.queueName(TransportRoute.TASK_RESULT)
                );
            }
        } finally {
            if (output != null) {
                output.releaseFirstAssignment();
            }
            if (scheduler != null) {
                scheduler.requestShutdownAfterDrain();
            }
            if (schedulerThread != null) {
                schedulerThread.join(2_000L);
                if (schedulerThread.isAlive()) {
                    schedulerThread.interrupt();
                    schedulerThread.join(2_000L);
                }
            }
            cleanup(transportConfig, topology, peerId);
        }
    }

    @Test
    void confirmedPersistentWorkerAssignmentMarksOutboxPublished() throws Exception {
        Assumptions.assumeTrue(liveTestEnabled(),
                "Set -D" + LIVE_TEST_PROPERTY + "=true or " + LIVE_TEST_ENV + "=true to run live RabbitMQ tests.");

        String token = "outbox-confirm-" + UUID.randomUUID().toString().replace("-", "");
        String peerId = "peer-" + token;
        String jobId = "job-" + token;
        RabbitMqTransportConfig config = liveConfig(token);
        RabbitMqTopology topology = new RabbitMqTopology(config);
        String peerQueue = topology.peerQueueName(TransportRoute.TASK_ASSIGN, peerId);

        try {
            cleanup(config, topology, peerId);

            try (DatabaseManager db = new DatabaseManager(tempDir.resolve(token + ".db").toString());
                 RabbitMqTransport coordinatorTransport = new RabbitMqTransport(config);
                 Connection peerConnection = connectionFactory(config)
                         .newConnection("taskflow-rabbitmq-live-outbox-confirm-peer");
                 Channel peerChannel = peerConnection.createChannel()) {
                coordinatorTransport.declareTopology();
                peerChannel.queueDeclare(peerQueue, false, true, true, topology.queueArguments());
                peerChannel.queueBind(
                        peerQueue,
                        topology.exchangeName(),
                        topology.peerRoutingKey(TransportRoute.TASK_ASSIGN, peerId)
                );

                RabbitMqSchedulerOutput output = new RabbitMqSchedulerOutput(coordinatorTransport);
                assertTrue(db.enqueueBrokerOutbox(output.taskAssignmentOutboxMessage(
                        new PeerInfo(peerId),
                        outboxAssignment(jobId)
                )).isPresent());

                try (RabbitMqOutboxReplayer replayer =
                             new RabbitMqOutboxReplayer(db, output, 10, 1_000L)) {
                    assertEquals(1, replayer.replayOnce());
                }

                GetResponse delivered = peerChannel.basicGet(peerQueue, false);
                assertNotNull(delivered, "Confirmed assignment was not present on its routed peer queue.");
                assertEquals(2, delivered.getProps().getDeliveryMode());
                assertEquals(
                        topology.peerRoutingKey(TransportRoute.TASK_ASSIGN, peerId),
                        delivered.getEnvelope().getRoutingKey()
                );
                peerChannel.basicAck(delivered.getEnvelope().getDeliveryTag(), false);
                assertEquals(List.of(), db.loadPendingBrokerOutbox(10));
            }
        } finally {
            cleanup(config, topology, peerId);
        }
    }

    @Test
    void connectionLossDuringWorkerAssignmentPublishLeavesOutboxReplayable() throws Exception {
        Assumptions.assumeTrue(liveTestEnabled(),
                "Set -D" + LIVE_TEST_PROPERTY + "=true or " + LIVE_TEST_ENV + "=true to run live RabbitMQ tests.");

        String token = "outbox-connection-loss-" + UUID.randomUUID().toString().replace("-", "");
        String peerId = "peer-" + token;
        String jobId = "job-" + token;
        RabbitMqTransportConfig config = liveConfig(token);
        RabbitMqTopology topology = new RabbitMqTopology(config);

        try {
            cleanup(config, topology, peerId);

            try (DatabaseManager db = new DatabaseManager(tempDir.resolve(token + ".db").toString());
                 RabbitMqTransport peerTransport = new RabbitMqTransport(config)) {
                RabbitMqTransport disconnectedCoordinator = new RabbitMqTransport(config);
                disconnectedCoordinator.declareTopology();

                BlockingQueue<TaskAssignMessage> assignments = new LinkedBlockingQueue<>();
                AtomicReference<Throwable> assignmentFailure = new AtomicReference<>();
                peerTransport.subscribePeer(TransportRoute.TASK_ASSIGN, peerId, delivery -> {
                    try {
                        assignments.add(captureAssignment(peerId, jobId, delivery));
                    } catch (Throwable e) {
                        assignmentFailure.set(e);
                        throw e;
                    }
                });

                RabbitMqSchedulerOutput disconnectedOutput =
                        new RabbitMqSchedulerOutput(disconnectedCoordinator);
                assertTrue(db.enqueueBrokerOutbox(disconnectedOutput.taskAssignmentOutboxMessage(
                        new PeerInfo(peerId),
                        outboxAssignment(jobId)
                )).isPresent());
                disconnectedCoordinator.close();

                try (RabbitMqOutboxReplayer failedReplay =
                             new RabbitMqOutboxReplayer(db, disconnectedOutput, 10, 1_000L)) {
                    assertEquals(0, failedReplay.replayOnce());
                }

                List<BrokerOutboxStore.OutboxRecord> pendingAfterConnectionLoss =
                        db.loadPendingBrokerOutbox(10);
                assertEquals(1, pendingAfterConnectionLoss.size());
                assertEquals(1, pendingAfterConnectionLoss.getFirst().attemptCount());
                assertFalse(pendingAfterConnectionLoss.getFirst().lastError().isBlank());

                try (RabbitMqTransport recoveredCoordinator = new RabbitMqTransport(config)) {
                    RabbitMqSchedulerOutput recoveredOutput =
                            new RabbitMqSchedulerOutput(recoveredCoordinator);
                    try (RabbitMqOutboxReplayer recoveredReplay =
                                 new RabbitMqOutboxReplayer(db, recoveredOutput, 10, 1_000L)) {
                        assertEquals(1, recoveredReplay.replayOnce());
                    }
                }

                TaskAssignMessage delivered =
                        awaitQueue(assignments, assignmentFailure, "assignment replay after connection loss");
                assertEquals("task-" + jobId + "-0", delivered.getTaskId());
                assertEquals(List.of(), db.loadPendingBrokerOutbox(10));
            }
        } finally {
            cleanup(config, topology, peerId);
        }
    }

    @Test
    void unroutableWorkerAssignmentLeavesOutboxReplayable() throws Exception {
        Assumptions.assumeTrue(liveTestEnabled(),
                "Set -D" + LIVE_TEST_PROPERTY + "=true or " + LIVE_TEST_ENV + "=true to run live RabbitMQ tests.");

        String token = "outbox-unroutable-" + UUID.randomUUID().toString().replace("-", "");
        String peerId = "peer-" + token;
        String jobId = "job-" + token;
        RabbitMqTransportConfig config = liveConfig(token);
        RabbitMqTopology topology = new RabbitMqTopology(config);

        try {
            cleanup(config, topology, peerId);

            try (DatabaseManager db = new DatabaseManager(tempDir.resolve(token + ".db").toString());
                 RabbitMqTransport coordinatorTransport = new RabbitMqTransport(config)) {
                coordinatorTransport.declareTopology();
                RabbitMqSchedulerOutput output = new RabbitMqSchedulerOutput(coordinatorTransport);
                assertTrue(db.enqueueBrokerOutbox(output.taskAssignmentOutboxMessage(
                        new PeerInfo(peerId),
                        outboxAssignment(jobId)
                )).isPresent());

                try (RabbitMqOutboxReplayer unroutableReplay =
                             new RabbitMqOutboxReplayer(db, output, 10, 1_000L)) {
                    assertEquals(0, unroutableReplay.replayOnce());
                }

                List<BrokerOutboxStore.OutboxRecord> pendingAfterReturn =
                        db.loadPendingBrokerOutbox(10);
                assertEquals(1, pendingAfterReturn.size());
                assertEquals(1, pendingAfterReturn.getFirst().attemptCount());
                assertEquals(
                        "publish_unconfirmed_or_unroutable",
                        pendingAfterReturn.getFirst().lastError()
                );

                try (RabbitMqTransport peerTransport = new RabbitMqTransport(config)) {
                    BlockingQueue<TaskAssignMessage> assignments = new LinkedBlockingQueue<>();
                    AtomicReference<Throwable> assignmentFailure = new AtomicReference<>();
                    peerTransport.subscribePeer(TransportRoute.TASK_ASSIGN, peerId, delivery -> {
                        try {
                            assignments.add(captureAssignment(peerId, jobId, delivery));
                        } catch (Throwable e) {
                            assignmentFailure.set(e);
                            throw e;
                        }
                    });

                    try (RabbitMqOutboxReplayer routedReplay =
                                 new RabbitMqOutboxReplayer(db, output, 10, 1_000L)) {
                        assertEquals(1, routedReplay.replayOnce());
                    }
                    TaskAssignMessage delivered =
                            awaitQueue(assignments, assignmentFailure, "assignment replay after peer route appeared");
                    assertEquals("task-" + jobId + "-0", delivered.getTaskId());
                }

                assertEquals(List.of(), db.loadPendingBrokerOutbox(10));
            }
        } finally {
            cleanup(config, topology, peerId);
        }
    }

    @Test
    void replaysSeededPendingOutboxRowsThroughLiveBroker() throws Exception {
        Assumptions.assumeTrue(liveTestEnabled(),
                "Set -D" + LIVE_TEST_PROPERTY + "=true or " + LIVE_TEST_ENV + "=true to run live RabbitMQ tests.");

        String token = "outbox-seed-" + UUID.randomUUID().toString().replace("-", "");
        String peerId = "peer-" + token;
        String jobId = "job-" + token;
        RabbitMqTransportConfig config = liveConfig(token);
        RabbitMqTopology topology = new RabbitMqTopology(config);

        try {
            cleanup(config, topology, peerId);

            try (DatabaseManager db = new DatabaseManager(tempDir.resolve(token + ".db").toString());
                 RabbitMqTransport coordinatorTransport = new RabbitMqTransport(config);
                 RabbitMqTransport peerTransport = new RabbitMqTransport(config)) {
                coordinatorTransport.declareTopology();
                RabbitMqSchedulerOutput output = new RabbitMqSchedulerOutput(coordinatorTransport);

                BlockingQueue<TaskAssignMessage> assignments = new LinkedBlockingQueue<>();
                AtomicReference<Throwable> assignmentFailure = new AtomicReference<>();
                peerTransport.subscribePeer(TransportRoute.TASK_ASSIGN, peerId, delivery -> {
                    try {
                        assignments.add(captureAssignment(peerId, jobId, delivery));
                    } catch (Throwable e) {
                        assignmentFailure.set(e);
                        throw e;
                    }
                });

                BlockingQueue<JobResultMessage> results = new LinkedBlockingQueue<>();
                AtomicReference<Throwable> resultFailure = new AtomicReference<>();
                peerTransport.subscribePeer(TransportRoute.JOB_RESULT, peerId, delivery -> {
                    try {
                        results.add(captureJobResult(jobId, delivery));
                    } catch (Throwable e) {
                        resultFailure.set(e);
                        throw e;
                    }
                });

                TaskAssignMessage assignment = new TaskAssignMessage(
                        "COORDINATOR",
                        Instant.now().toString(),
                        "task-" + jobId + "-0",
                        jobId,
                        TestTaskPlugin.TASK_TYPE,
                        1,
                        "550e8400-e29b-41d4-a716-446655440000",
                        1_780_000_000_000L,
                        "alpha",
                        ""
                );
                JobResultMessage result = new JobResultMessage(
                        "COORDINATOR",
                        Instant.now().toString(),
                        jobId,
                        TestTaskPlugin.TASK_TYPE,
                        true,
                        List.of("processed-alpha")
                );

                assertTrue(db.enqueueBrokerOutbox(output.taskAssignmentOutboxMessage(
                        new PeerInfo(peerId, SchedulerConfig.defaults(), List.of(TestTaskPlugin.TASK_TYPE)),
                        assignment
                )).isPresent());
                assertTrue(db.enqueueBrokerOutbox(output.jobResultOutboxMessage(peerId, result)).isPresent());
                assertEquals(2, db.loadPendingBrokerOutbox(10).size());

                RabbitMqOutboxReplayer replayer = new RabbitMqOutboxReplayer(db, output, 10, 1_000L);
                assertEquals(2, replayer.replayOnce());

                TaskAssignMessage deliveredAssignment = awaitQueue(assignments, assignmentFailure, "replayed task assignment");
                JobResultMessage deliveredResult = awaitQueue(results, resultFailure, "replayed job result");
                assertEquals(assignment.getTaskId(), deliveredAssignment.getTaskId());
                assertEquals(List.of("processed-alpha"), deliveredResult.getResultsByTaskId());
                assertEquals(List.of(), db.loadPendingBrokerOutbox(10));
            }
        } finally {
            cleanup(config, topology, peerId);
        }
    }

    @Test
    void outboxMarkFailureReplaysDuplicateAssignmentWithoutDuplicateAcceptedResult() throws Exception {
        Assumptions.assumeTrue(liveTestEnabled(),
                "Set -D" + LIVE_TEST_PROPERTY + "=true or " + LIVE_TEST_ENV + "=true to run live RabbitMQ tests.");

        String token = "outbox-dup-" + UUID.randomUUID().toString().replace("-", "");
        String peerId = "peer-" + token;
        String jobId = "job-" + token;
        RabbitMqTransportConfig config = liveConfig(token);
        RabbitMqTopology topology = new RabbitMqTopology(config);
        Thread schedulerThread = null;

        try {
            cleanup(config, topology, peerId);

            try (FailFirstPublishedMarkDatabaseManager db =
                         new FailFirstPublishedMarkDatabaseManager(
                                 tempDir.resolve(token + ".db").toString()
                         );
                 RabbitMqTransport coordinatorTransport = new RabbitMqTransport(config);
                 RabbitMqTransport peerTransport = new RabbitMqTransport(config)) {
                coordinatorTransport.declareTopology();

                BlockingQueue<MessageEnvelope> schedulerMailbox = new LinkedBlockingQueue<>();
                InMemoryPeerRegistry registry = new InMemoryPeerRegistry(db);
                registry.register(peerId, new PeerInfo(
                        peerId,
                        SchedulerConfig.defaults(),
                        List.of(TestTaskPlugin.TASK_TYPE)
                ));

                RabbitMqSchedulerOutput output = new RabbitMqSchedulerOutput(coordinatorTransport);
                TaskScheduler scheduler = new TaskScheduler(
                        schedulerMailbox,
                        registry,
                        db,
                        output,
                        SchedulerConfig.defaults()
                );
                schedulerThread = new Thread(scheduler, "rabbitmq-outbox-duplicate-live-test-scheduler");
                schedulerThread.start();

                CountDownLatch taskResultsAcknowledged = new CountDownLatch(2);
                AtomicReference<Throwable> taskResultAckFailure = new AtomicReference<>();
                coordinatorTransport.subscribe(TransportRoute.TASK_RESULT,
                        delivery -> enqueueForScheduler(
                                schedulerMailbox,
                                delivery,
                                taskResultsAcknowledged,
                                taskResultAckFailure
                        ));

                BlockingQueue<TaskAssignMessage> assignments = new LinkedBlockingQueue<>();
                AtomicReference<Throwable> assignmentFailure = new AtomicReference<>();
                peerTransport.subscribePeer(TransportRoute.TASK_ASSIGN, peerId, delivery -> {
                    try {
                        assignments.add(captureAssignment(peerId, jobId, delivery));
                    } catch (Throwable e) {
                        assignmentFailure.set(e);
                        throw e;
                    }
                });

                BlockingQueue<JobResultMessage> results = new LinkedBlockingQueue<>();
                AtomicReference<Throwable> resultFailure = new AtomicReference<>();
                peerTransport.subscribePeer(TransportRoute.JOB_RESULT, peerId, delivery -> {
                    try {
                        results.add(captureJobResult(jobId, delivery));
                    } catch (Throwable e) {
                        resultFailure.set(e);
                        throw e;
                    }
                });

                schedulerMailbox.put(new MessageEnvelope(
                        new JobSubmitMessage(
                                peerId,
                                Instant.now().toString(),
                                jobId,
                                TestTaskPlugin.TASK_TYPE,
                                List.of("alpha"),
                                "",
                                "token-" + jobId
                        ),
                        peerId
                ));

                TaskAssignMessage firstAssignment =
                        awaitQueue(assignments, assignmentFailure, "initial task assignment");
                db.awaitFirstPublishedMarkAttempt();
                List<BrokerOutboxStore.OutboxRecord> pendingAfterMarkFailure =
                        db.loadPendingBrokerOutbox(10);
                assertEquals(1, pendingAfterMarkFailure.size());
                assertEquals(TransportRoute.TASK_ASSIGN, pendingAfterMarkFailure.getFirst().message().route());
                assertEquals(1, db.publishedMarkAttempts());

                RabbitMqOutboxReplayer replayer = new RabbitMqOutboxReplayer(
                        db,
                        new RabbitMqSchedulerOutput(coordinatorTransport),
                        10,
                        1_000L
                );
                assertEquals(1, replayer.replayOnce());
                TaskAssignMessage replayedAssignment =
                        awaitQueue(assignments, assignmentFailure, "replayed duplicate task assignment");
                assertEquals(firstAssignment.getTaskId(), replayedAssignment.getTaskId());
                assertEquals(firstAssignment.getAttemptNumber(), replayedAssignment.getAttemptNumber());
                assertEquals(firstAssignment.getAssignmentId(), replayedAssignment.getAssignmentId());
                assertEquals(List.of(), db.loadPendingBrokerOutbox(10));

                TaskResultMessage taskResult = new TaskResultMessage(
                        peerId,
                        Instant.now().toString(),
                        firstAssignment.getTaskId(),
                        firstAssignment.getJobId(),
                        firstAssignment.getAttemptNumber(),
                        firstAssignment.getAssignmentId(),
                        "processed-" + firstAssignment.getPayload(),
                        true,
                        null
                );
                peerTransport.publish(new OutboundTransportMessage(TransportRoute.TASK_RESULT, peerId, taskResult));
                peerTransport.publish(new OutboundTransportMessage(TransportRoute.TASK_RESULT, peerId, taskResult));

                JobResultMessage finalResult = awaitQueue(results, resultFailure, "final job result");
                awaitDelivery(taskResultsAcknowledged, taskResultAckFailure, "duplicate task-result acknowledgements");
                assertEquals(List.of("processed-alpha"), finalResult.getResultsByTaskId());
                assertNull(results.poll(1, TimeUnit.SECONDS), "Duplicate task result produced a second final job result.");
                assertEquals(List.of(), db.loadPendingBrokerOutbox(10));

                List<JobStateStore.TaskAttemptRecord> attempts = db.loadTaskAttempts(jobId);
                assertEquals(1, attempts.size());
                assertEquals(JobStateStore.TaskAttemptOutcome.SUCCEEDED, attempts.getFirst().outcome());
                List<DatabaseManager.JobRecord> matchingJobs = db.getJobHistory().stream()
                        .filter(job -> jobId.equals(job.jobId()))
                        .toList();
                assertEquals(1, matchingJobs.size());
                assertEquals("COMPLETED", matchingJobs.getFirst().status());
            }
        } finally {
            if (schedulerThread != null) {
                schedulerThread.interrupt();
                schedulerThread.join(2_000);
            }
            cleanup(config, topology, peerId);
        }
    }

    @Test
    void deliveryBeforeAcknowledgementIsRedeliveredAfterCoordinatorConnectionCloses() throws Exception {
        Assumptions.assumeTrue(liveTestEnabled(),
                "Set -D" + LIVE_TEST_PROPERTY + "=true or " + LIVE_TEST_ENV + "=true to run live RabbitMQ tests.");

        String token = "pre-ack-redelivery-" + UUID.randomUUID().toString().replace("-", "");
        String peerId = "peer-" + token;
        String jobId = "job-" + token;
        RabbitMqTransportConfig config = liveConfig(token);
        RabbitMqTopology topology = new RabbitMqTopology(config);
        RabbitMqTransport firstCoordinator = null;

        try {
            cleanup(config, topology, peerId);
            firstCoordinator = new RabbitMqTransport(config);
            firstCoordinator.declareTopology();

            CountDownLatch firstDeliveryDeferred = new CountDownLatch(1);
            AtomicReference<Throwable> firstDeliveryFailure = new AtomicReference<>();
            firstCoordinator.subscribe(TransportRoute.JOB_SUBMIT, delivery -> {
                assertDelivery(firstDeliveryDeferred, firstDeliveryFailure, () -> {
                    JobSubmitMessage submit = assertInstanceOf(
                            JobSubmitMessage.class,
                            delivery.message()
                    );
                    assertEquals(jobId, submit.getJobId());
                    assertNotNull(delivery.acknowledgement());
                    delivery.acknowledgement().defer();
                });
            });

            try (RabbitMqTransport peerTransport = new RabbitMqTransport(config)) {
                assertTrue(peerTransport.publish(new OutboundTransportMessage(
                        TransportRoute.JOB_SUBMIT,
                        peerId,
                        jobSubmission(peerId, jobId, List.of("alpha"))
                )));
                awaitDelivery(
                        firstDeliveryDeferred,
                        firstDeliveryFailure,
                        "deferred pre-ack job submission"
                );
            }

            firstCoordinator.close();
            firstCoordinator = null;

            CountDownLatch redelivered = new CountDownLatch(1);
            AtomicReference<Throwable> redeliveryFailure = new AtomicReference<>();
            try (Connection connection = connectionFactory(config)
                    .newConnection("taskflow-rabbitmq-live-pre-ack-redelivery");
                 Channel channel = connection.createChannel()) {
                channel.basicConsume(
                        topology.queueName(TransportRoute.JOB_SUBMIT),
                        false,
                        (tag, delivery) -> assertDelivery(redelivered, redeliveryFailure, () -> {
                            assertTrue(
                                    delivery.getEnvelope().isRedeliver(),
                                    "RabbitMQ did not mark the unacknowledged delivery as redelivered."
                            );
                            InboundTransportMessage decoded = new transport.rabbitmq.RabbitMqMessageCodec()
                                    .decode(delivery.getBody(), TransportRoute.JOB_SUBMIT, null);
                            JobSubmitMessage submit = assertInstanceOf(
                                    JobSubmitMessage.class,
                                    decoded.message()
                            );
                            assertEquals(jobId, submit.getJobId());
                            channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                        }),
                        tag -> {
                        }
                );
                awaitDelivery(redelivered, redeliveryFailure, "pre-ack broker redelivery");
            }

            assertQueueDrained(config, topology.queueName(TransportRoute.JOB_SUBMIT));
        } finally {
            closeQuietly(firstCoordinator);
            cleanup(config, topology, peerId);
        }
    }

    @Test
    void durableCommitBeforeLostAcknowledgementRedeliversAsHarmlessDuplicate() throws Exception {
        Assumptions.assumeTrue(liveTestEnabled(),
                "Set -D" + LIVE_TEST_PROPERTY + "=true or " + LIVE_TEST_ENV + "=true to run live RabbitMQ tests.");

        String token = "post-commit-redelivery-" + UUID.randomUUID().toString().replace("-", "");
        String peerId = "peer-" + token;
        String jobId = "job-" + token;
        RabbitMqTransportConfig config = liveConfig(token);
        RabbitMqTopology topology = new RabbitMqTopology(config);
        RabbitMqTransport firstCoordinator = null;
        RabbitMqTransport replacementCoordinator = null;
        Thread schedulerThread = null;

        try {
            cleanup(config, topology, peerId);

            try (DatabaseManager db = new DatabaseManager(tempDir.resolve(token + ".db").toString());
                 RabbitMqTransport peerTransport = new RabbitMqTransport(config)) {
                firstCoordinator = new RabbitMqTransport(config);
                firstCoordinator.declareTopology();

                BlockingQueue<MessageEnvelope> schedulerMailbox = new LinkedBlockingQueue<>();
                InMemoryPeerRegistry registry = new InMemoryPeerRegistry(db);
                PeerInfo peer = new PeerInfo(
                        peerId,
                        SchedulerConfig.defaults(),
                        List.of(TestTaskPlugin.TASK_TYPE)
                );
                registry.register(peerId, peer);
                TaskScheduler scheduler = new TaskScheduler(
                        schedulerMailbox,
                        registry,
                        db,
                        new RabbitMqSchedulerOutput(firstCoordinator),
                        SchedulerConfig.defaults()
                );
                schedulerThread = new Thread(
                        scheduler,
                        "rabbitmq-post-commit-redelivery-live-test-scheduler"
                );
                schedulerThread.start();

                BlockingQueue<TaskAssignMessage> assignments = new LinkedBlockingQueue<>();
                AtomicReference<Throwable> assignmentFailure = new AtomicReference<>();
                peerTransport.subscribePeer(TransportRoute.TASK_ASSIGN, peerId, delivery -> {
                    try {
                        TaskAssignMessage assignment = assertInstanceOf(
                                TaskAssignMessage.class,
                                delivery.message()
                        );
                        assertEquals(peerId, assignment.getNodeId());
                        assertEquals(jobId, assignment.getJobId());
                        assertEquals(TestTaskPlugin.TASK_TYPE, assignment.getTaskType());
                        assertTrue(List.of("alpha", "beta").contains(assignment.getPayload()));
                        assignments.add(assignment);
                    } catch (Throwable e) {
                        assignmentFailure.set(e);
                        throw e;
                    }
                });

                CountDownLatch acknowledgementLost = new CountDownLatch(1);
                AtomicReference<Throwable> closeFailure = new AtomicReference<>();
                AtomicReference<String> attemptedDisposition = new AtomicReference<>();
                RabbitMqTransport coordinatorToClose = firstCoordinator;
                firstCoordinator.subscribe(TransportRoute.TASK_RESULT, delivery -> {
                    TaskResultMessage result = assertInstanceOf(
                            TaskResultMessage.class,
                            delivery.message()
                    );
                    TransportAcknowledgement acknowledgement = delivery.acknowledgement();
                    assertNotNull(acknowledgement);
                    acknowledgement.defer();
                    schedulerMailbox.put(new MessageEnvelope(
                            result,
                            delivery.fromNodeId(),
                            new CloseBeforeAcknowledgement(
                                    acknowledgement,
                                    coordinatorToClose,
                                    acknowledgementLost,
                                    closeFailure,
                                    attemptedDisposition
                            )
                    ));
                });

                schedulerMailbox.put(new MessageEnvelope(
                        jobSubmission(peerId, jobId, List.of("alpha", "beta")),
                        peerId
                ));

                TaskAssignMessage first = awaitQueue(
                        assignments,
                        assignmentFailure,
                        "first assignment before post-commit acknowledgement loss"
                );
                TaskAssignMessage second = awaitQueue(
                        assignments,
                        assignmentFailure,
                        "second assignment before post-commit acknowledgement loss"
                );
                assertNotEquals(first.getTaskId(), second.getTaskId());
                TaskAssignMessage committedAssignment = "alpha".equals(first.getPayload())
                        ? first
                        : second;

                assertTrue(peerTransport.publish(new OutboundTransportMessage(
                        TransportRoute.TASK_RESULT,
                        peerId,
                        taskResult(peerId, committedAssignment, "committed-once", true, null)
                )));
                awaitDelivery(
                        acknowledgementLost,
                        closeFailure,
                        "connection close at the post-commit/pre-ack failpoint"
                );
                firstCoordinator = null;
                assertEquals("ACK", attemptedDisposition.get());

                DatabaseManager.TaskRecord committedTask = db.getTasksForJob(jobId).stream()
                        .filter(task -> committedAssignment.getTaskId().equals(task.taskId()))
                        .findFirst()
                        .orElseThrow();
                assertEquals("COMPLETED", committedTask.status());
                assertEquals(1, scheduler.getMetricsSnapshot().successCount());
                assertEquals(0, scheduler.getMetricsSnapshot().duplicateResultCount());
                assertEquals(1L, db.loadTaskAttempts(jobId).stream()
                        .filter(attempt -> attempt.outcome() == JobStateStore.TaskAttemptOutcome.SUCCEEDED)
                        .count());

                BlockingQueue<ResultSettlement> duplicateSettlements = new LinkedBlockingQueue<>();
                AtomicReference<Throwable> duplicateSettlementFailure = new AtomicReference<>();
                replacementCoordinator = new RabbitMqTransport(config);
                replacementCoordinator.subscribe(TransportRoute.TASK_RESULT,
                        delivery -> enqueueTaskResultForScheduler(
                                schedulerMailbox,
                                delivery,
                                duplicateSettlements,
                                duplicateSettlementFailure
                        ));

                ResultSettlement duplicateSettlement = awaitQueue(
                        duplicateSettlements,
                        duplicateSettlementFailure,
                        "duplicate result acknowledgement after connection recovery"
                );
                assertAcknowledged(duplicateSettlement, committedAssignment);

                DatabaseManager.TaskRecord afterDuplicate = db.getTasksForJob(jobId).stream()
                        .filter(task -> committedAssignment.getTaskId().equals(task.taskId()))
                        .findFirst()
                        .orElseThrow();
                assertEquals(committedTask, afterDuplicate);
                assertEquals(1, scheduler.getMetricsSnapshot().successCount());
                assertEquals(1, scheduler.getMetricsSnapshot().duplicateResultCount());
                assertEquals(1L, db.loadTaskAttempts(jobId).stream()
                        .filter(attempt -> attempt.outcome() == JobStateStore.TaskAttemptOutcome.SUCCEEDED)
                        .count());
                assertEquals(1, peer.getActiveTasks());
                assertEquals(1L, peer.getCompletedTasks());
                assertQueueDrained(config, topology.queueName(TransportRoute.TASK_RESULT));
            }
        } finally {
            if (schedulerThread != null) {
                schedulerThread.interrupt();
                schedulerThread.join(2_000L);
            }
            closeQuietly(replacementCoordinator);
            closeQuietly(firstCoordinator);
            cleanup(config, topology, peerId);
        }
    }

    @Test
    void sameWorkerAbaResultCannotCommitThroughLiveBroker() throws Exception {
        Assumptions.assumeTrue(liveTestEnabled(),
                "Set -D" + LIVE_TEST_PROPERTY + "=true or " + LIVE_TEST_ENV + "=true to run live RabbitMQ tests.");

        String token = "same-worker-aba-" + UUID.randomUUID().toString().replace("-", "");
        String peerId = "peer-" + token;
        String jobId = "job-" + token;
        RabbitMqTransportConfig config = liveConfig(token);
        RabbitMqTopology topology = new RabbitMqTopology(config);
        Thread schedulerThread = null;

        try {
            cleanup(config, topology, peerId);

            try (DatabaseManager db = new DatabaseManager(tempDir.resolve(token + ".db").toString());
                 RabbitMqTransport coordinatorTransport = new RabbitMqTransport(config);
                 RabbitMqTransport peerTransport = new RabbitMqTransport(config)) {
                coordinatorTransport.declareTopology();

                BlockingQueue<MessageEnvelope> schedulerMailbox = new LinkedBlockingQueue<>();
                InMemoryPeerRegistry registry = new InMemoryPeerRegistry(db);
                PeerInfo peer = new PeerInfo(
                        peerId,
                        SchedulerConfig.defaults(),
                        List.of(TestTaskPlugin.TASK_TYPE)
                );
                registry.register(peerId, peer);
                TaskScheduler scheduler = new TaskScheduler(
                        schedulerMailbox,
                        registry,
                        db,
                        new RabbitMqSchedulerOutput(coordinatorTransport),
                        SchedulerConfig.defaults()
                );
                schedulerThread = new Thread(scheduler, "rabbitmq-same-worker-aba-live-test-scheduler");
                schedulerThread.start();

                BlockingQueue<ResultSettlement> resultSettlements = new LinkedBlockingQueue<>();
                AtomicReference<Throwable> taskResultSettlementFailure = new AtomicReference<>();
                coordinatorTransport.subscribe(TransportRoute.TASK_RESULT,
                        delivery -> enqueueTaskResultForScheduler(
                                schedulerMailbox,
                                delivery,
                                resultSettlements,
                                taskResultSettlementFailure
                        ));

                BlockingQueue<TaskAssignMessage> assignments = new LinkedBlockingQueue<>();
                AtomicReference<Throwable> assignmentFailure = new AtomicReference<>();
                peerTransport.subscribePeer(TransportRoute.TASK_ASSIGN, peerId, delivery -> {
                    try {
                        assignments.add(captureAssignment(peerId, jobId, delivery));
                    } catch (Throwable e) {
                        assignmentFailure.set(e);
                        throw e;
                    }
                });

                BlockingQueue<JobResultMessage> results = new LinkedBlockingQueue<>();
                AtomicReference<Throwable> resultFailure = new AtomicReference<>();
                peerTransport.subscribePeer(TransportRoute.JOB_RESULT, peerId, delivery -> {
                    try {
                        results.add(captureJobResult(jobId, delivery));
                    } catch (Throwable e) {
                        resultFailure.set(e);
                        throw e;
                    }
                });

                schedulerMailbox.put(new MessageEnvelope(
                        new JobSubmitMessage(
                                peerId,
                                Instant.now().toString(),
                                jobId,
                                TestTaskPlugin.TASK_TYPE,
                                List.of("alpha"),
                                "",
                                "token-" + jobId
                        ),
                        peerId
                ));

                TaskAssignMessage first = awaitQueue(
                        assignments,
                        assignmentFailure,
                        "same-worker ABA attempt 1 / assignment X"
                );
                assertEquals(1, first.getAttemptNumber());

                peerTransport.publish(new OutboundTransportMessage(
                        TransportRoute.TASK_RESULT,
                        peerId,
                        taskResult(peerId, first, null, false, "attempt 1 deliberately failed")
                ));
                assertAcknowledged(awaitQueue(
                        resultSettlements,
                        taskResultSettlementFailure,
                        "attempt 1 failure acknowledgement"
                ), first);

                TaskAssignMessage current = awaitQueue(
                        assignments,
                        assignmentFailure,
                        "same-worker ABA attempt 2 / assignment Y"
                );
                assertEquals(first.getTaskId(), current.getTaskId());
                assertEquals(2, current.getAttemptNumber());
                assertNotEquals(first.getAssignmentId(), current.getAssignmentId());

                DatabaseManager.TaskRecord beforeStale = db.getTasksForJob(jobId).getFirst();
                long successesBeforeStale = scheduler.getMetricsSnapshot().successCount();
                long failuresBeforeStale = scheduler.getMetricsSnapshot().failureCount();
                int activeTasksBeforeStale = peer.getActiveTasks();
                long completedTasksBeforeStale = peer.getCompletedTasks();
                assertCurrentLiveAssignment(beforeStale, peerId, current);
                assertNull(loadedJobs(db).getFirst().tasks().getFirst().resultPayload());

                peerTransport.publish(new OutboundTransportMessage(
                        TransportRoute.TASK_RESULT,
                        peerId,
                        taskResult(peerId, first, "obsolete-result", true, null)
                ));
                assertAcknowledged(awaitQueue(
                        resultSettlements,
                        taskResultSettlementFailure,
                        "obsolete attempt 1 result acknowledgement"
                ), first);

                DatabaseManager.TaskRecord afterStale = db.getTasksForJob(jobId).getFirst();
                assertCurrentLiveAssignment(afterStale, peerId, current);
                assertEquals(beforeStale.startedAt(), afterStale.startedAt());
                assertEquals(beforeStale.leaseOwnerId(), afterStale.leaseOwnerId());
                assertEquals(beforeStale.leaseExpiresAt(), afterStale.leaseExpiresAt());
                assertEquals(beforeStale.completedAt(), afterStale.completedAt());
                assertEquals(beforeStale.durationMs(), afterStale.durationMs());
                assertNull(loadedJobs(db).getFirst().tasks().getFirst().resultPayload());
                assertEquals("RUNNING", db.getJobHistory().stream()
                        .filter(job -> jobId.equals(job.jobId()))
                        .findFirst()
                        .orElseThrow()
                        .status());
                assertEquals(successesBeforeStale, scheduler.getMetricsSnapshot().successCount());
                assertEquals(failuresBeforeStale, scheduler.getMetricsSnapshot().failureCount());
                assertEquals(1, scheduler.getMetricsSnapshot().staleResultCount());
                assertEquals(activeTasksBeforeStale, peer.getActiveTasks());
                assertEquals(completedTasksBeforeStale, peer.getCompletedTasks());
                assertNull(results.poll(300, TimeUnit.MILLISECONDS), "Obsolete result completed the live job.");

                List<JobStateStore.TaskAttemptRecord> attemptsAfterStale = db.loadTaskAttempts(jobId);
                assertEquals(2, attemptsAfterStale.size());
                assertEquals(first.getAttemptNumber(), attemptsAfterStale.getFirst().attemptNumber());
                assertEquals(first.getAssignmentId(), attemptsAfterStale.getFirst().assignmentId());
                assertEquals(peerId, attemptsAfterStale.getFirst().peerId());
                assertEquals(JobStateStore.TaskAttemptOutcome.RETRY_SCHEDULED,
                        attemptsAfterStale.getFirst().outcome());
                assertEquals(current.getAttemptNumber(), attemptsAfterStale.get(1).attemptNumber());
                assertEquals(current.getAssignmentId(), attemptsAfterStale.get(1).assignmentId());
                assertEquals(peerId, attemptsAfterStale.get(1).peerId());
                assertEquals(JobStateStore.TaskAttemptOutcome.RUNNING, attemptsAfterStale.get(1).outcome());

                peerTransport.publish(new OutboundTransportMessage(
                        TransportRoute.TASK_RESULT,
                        peerId,
                        taskResult(peerId, current, "current-result", true, null)
                ));
                assertAcknowledged(awaitQueue(
                        resultSettlements,
                        taskResultSettlementFailure,
                        "current attempt 2 result acknowledgement"
                ), current);
                JobResultMessage finalResult = awaitQueue(results, resultFailure, "same-worker ABA final result");

                assertEquals(List.of("current-result"), finalResult.getResultsByTaskId());
                assertNull(results.poll(1, TimeUnit.SECONDS), "Same-worker ABA produced a second final result.");
                DatabaseManager.TaskRecord completed = db.getTasksForJob(jobId).getFirst();
                assertEquals("COMPLETED", completed.status());
                assertEquals(2, completed.attemptNumber());
                assertEquals(current.getAssignmentId(), completed.assignmentId());
                assertEquals("COMPLETED", db.getJobHistory().stream()
                        .filter(job -> jobId.equals(job.jobId()))
                        .findFirst()
                        .orElseThrow()
                        .status());
                List<JobStateStore.TaskAttemptRecord> finalAttempts = db.loadTaskAttempts(jobId);
                assertEquals(2, finalAttempts.size());
                assertEquals(JobStateStore.TaskAttemptOutcome.RETRY_SCHEDULED,
                        finalAttempts.getFirst().outcome());
                assertEquals(JobStateStore.TaskAttemptOutcome.SUCCEEDED, finalAttempts.get(1).outcome());
                assertEquals(1, finalAttempts.stream()
                        .filter(attempt -> attempt.outcome() == JobStateStore.TaskAttemptOutcome.SUCCEEDED)
                        .count());
                assertEquals(
                        List.of("current-result"),
                        db.loadCompletedJobResult(jobId).orElseThrow().resultsByTaskId()
                );
                assertEquals(1, scheduler.getMetricsSnapshot().successCount());
                assertEquals(1, scheduler.getMetricsSnapshot().staleResultCount());
                assertEquals(0, peer.getActiveTasks());
                assertEquals(1L, peer.getCompletedTasks());
                assertEquals(List.of(), db.loadPendingBrokerOutbox(10));
                assertQueueDrained(config, topology.queueName(TransportRoute.TASK_RESULT));
            }
        } finally {
            if (schedulerThread != null) {
                schedulerThread.interrupt();
                schedulerThread.join(2_000);
            }
            cleanup(config, topology, peerId);
        }
    }

    private static List<JobStateStore.ResumableJobState> loadedJobs(DatabaseManager db) {
        JobStateStore.RecoveryLoadResult load = db.loadRunningJobsForResume();
        assertTrue(load.loaded());
        return load.jobs();
    }

    private static TaskAssignMessage outboxAssignment(String jobId) {
        return new TaskAssignMessage(
                "COORDINATOR",
                Instant.now().toString(),
                "task-" + jobId + "-0",
                jobId,
                TestTaskPlugin.TASK_TYPE,
                1,
                "550e8400-e29b-41d4-a716-446655440000",
                1_780_000_000_000L,
                "alpha",
                ""
        );
    }

    private static JobSubmitMessage jobSubmission(String peerId,
                                                  String jobId,
                                                  List<Object> payloads) {
        return new JobSubmitMessage(
                peerId,
                Instant.now().toString(),
                jobId,
                TestTaskPlugin.TASK_TYPE,
                payloads,
                "",
                "token-" + jobId
        );
    }

    private static void enqueueForScheduler(BlockingQueue<MessageEnvelope> schedulerMailbox,
                                            InboundTransportMessage delivery,
                                            CountDownLatch acknowledged,
                                            AtomicReference<Throwable> acknowledgementFailure)
            throws InterruptedException {
        if (delivery.acknowledgement() != null) {
            delivery.acknowledgement().defer();
        }
        TransportAcknowledgement acknowledgement = delivery.acknowledgement();
        if (acknowledgement != null && acknowledged != null) {
            acknowledgement = new ObservedAcknowledgement(
                    acknowledgement,
                    acknowledged,
                    acknowledgementFailure
            );
        }
        schedulerMailbox.put(new MessageEnvelope(
                delivery.message(),
                delivery.fromNodeId(),
                acknowledgement
        ));
    }

    private static void enqueueTaskResultForScheduler(
            BlockingQueue<MessageEnvelope> schedulerMailbox,
            InboundTransportMessage delivery,
            BlockingQueue<ResultSettlement> settlements,
            AtomicReference<Throwable> settlementFailure) throws InterruptedException {
        try {
            TaskResultMessage result = assertInstanceOf(TaskResultMessage.class, delivery.message());
            TransportAcknowledgement acknowledgement = delivery.acknowledgement();
            if (acknowledgement == null) {
                throw new AssertionError("Live task-result delivery did not expose an acknowledgement.");
            }
            acknowledgement.defer();
            schedulerMailbox.put(new MessageEnvelope(
                    result,
                    delivery.fromNodeId(),
                    new ResultDispositionAcknowledgement(
                            acknowledgement,
                            result.getAttemptNumber(),
                            result.getAssignmentId(),
                            settlements,
                            settlementFailure
                    )
            ));
        } catch (InterruptedException e) {
            settlementFailure.compareAndSet(null, e);
            throw e;
        } catch (RuntimeException | Error e) {
            settlementFailure.compareAndSet(null, e);
            throw e;
        }
    }

    private static TaskResultMessage taskResult(String peerId,
                                                TaskAssignMessage assignment,
                                                Object payload,
                                                boolean successful,
                                                String errorMessage) {
        return new TaskResultMessage(
                peerId,
                Instant.now().toString(),
                assignment.getTaskId(),
                assignment.getJobId(),
                assignment.getAttemptNumber(),
                assignment.getAssignmentId(),
                payload,
                successful,
                errorMessage
        );
    }

    private static void assertAcknowledged(ResultSettlement settlement, TaskAssignMessage assignment) {
        assertEquals(assignment.getAttemptNumber(), settlement.attemptNumber());
        assertEquals(assignment.getAssignmentId(), settlement.assignmentId());
        assertEquals("ACK", settlement.disposition());
    }

    private static void assertCurrentLiveAssignment(DatabaseManager.TaskRecord task,
                                                    String peerId,
                                                    TaskAssignMessage assignment) {
        assertEquals("ASSIGNED", task.status());
        assertEquals(peerId, task.assignedPeerId());
        assertEquals(assignment.getAttemptNumber(), task.attemptNumber());
        assertEquals(assignment.getAssignmentId(), task.assignmentId());
        assertTrue(task.leaseExpiresAt() > 0L);
    }

    private static void handleHeartbeat(InMemoryPeerRegistry registry,
                                        InboundTransportMessage delivery,
                                        CountDownLatch registered) {
        Message message = delivery.message();
        PongMessage heartbeat = assertInstanceOf(PongMessage.class, message);
        String peerNodeId = delivery.fromNodeId();
        if (peerNodeId == null || peerNodeId.isBlank()) {
            peerNodeId = heartbeat.getNodeId();
        }
        PeerInfo peer = registry.get(peerNodeId);
        if (peer == null) {
            registry.register(peerNodeId, new PeerInfo(
                    peerNodeId,
                    SchedulerConfig.defaults(),
                    List.of()
            ));
        }
        registry.updateHeartbeat(peerNodeId, heartbeat);
        registered.countDown();
    }

    private static void captureAssignment(String peerId,
                                          String jobId,
                                          AtomicReference<TaskAssignMessage> assignment,
                                          InboundTransportMessage delivery) {
        assignment.set(captureAssignment(peerId, jobId, delivery));
    }

    private static TaskAssignMessage captureAssignment(String peerId,
                                                       String jobId,
                                                       InboundTransportMessage delivery) {
        assertEquals(TransportRoute.TASK_ASSIGN, delivery.route());
        TaskAssignMessage message = assertInstanceOf(TaskAssignMessage.class, delivery.message());
        assertEquals(peerId, message.getNodeId());
        assertEquals(jobId, message.getJobId());
        assertEquals(TestTaskPlugin.TASK_TYPE, message.getTaskType());
        assertEquals("alpha", message.getPayload());
        return message;
    }

    private static void captureJobResult(String jobId,
                                         AtomicReference<JobResultMessage> jobResult,
                                         InboundTransportMessage delivery) {
        jobResult.set(captureJobResult(jobId, delivery));
    }

    private static JobResultMessage captureJobResult(String jobId,
                                                     InboundTransportMessage delivery) {
        assertEquals(TransportRoute.JOB_RESULT, delivery.route());
        assertEquals(RabbitMqRuntimeDefaults.COORDINATOR_NODE_ID, delivery.fromNodeId());
        JobResultMessage message = assertInstanceOf(JobResultMessage.class, delivery.message());
        assertEquals("COORDINATOR", message.getNodeId());
        assertEquals(jobId, message.getJobId());
        assertEquals(TestTaskPlugin.TASK_TYPE, message.getTaskType());
        assertTrue(message.isSuccessful());
        return message;
    }

    private static void assertDelivery(CountDownLatch received,
                                       AtomicReference<Throwable> failure,
                                       CheckedAssertion assertion) {
        try {
            assertion.run();
        } catch (Throwable assertionError) {
            failure.set(assertionError);
        } finally {
            received.countDown();
        }
    }

    private static void awaitDelivery(CountDownLatch received,
                                      AtomicReference<Throwable> failure,
                                      String description) throws InterruptedException {
        assertTrue(received.await(10, TimeUnit.SECONDS), "Timed out waiting for " + description);
        Throwable assertionError = failure.get();
        if (assertionError != null) {
            fail(assertionError);
        }
    }

    private static <T> T awaitQueue(BlockingQueue<T> queue,
                                    AtomicReference<Throwable> failure,
                                    String description) throws InterruptedException {
        T item = queue.poll(10, TimeUnit.SECONDS);
        assertTrue(item != null, "Timed out waiting for " + description);
        Throwable assertionError = failure.get();
        if (assertionError != null) {
            fail(assertionError);
        }
        return item;
    }

    private static void assertQueueDrained(RabbitMqTransportConfig config, String queueName) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            if (messageCount(config, queueName) == 0) {
                return;
            }
            Thread.sleep(100);
        }
        assertEquals(0, messageCount(config, queueName), "Expected RabbitMQ queue to drain: " + queueName);
    }

    private static long messageCount(RabbitMqTransportConfig config, String queueName) throws Exception {
        try (Connection connection = connectionFactory(config).newConnection("taskflow-rabbitmq-live-e2e-inspect");
             Channel channel = connection.createChannel()) {
            return channel.queueDeclarePassive(queueName).getMessageCount();
        }
    }

    @FunctionalInterface
    private interface CheckedAssertion {
        void run() throws Exception;
    }

    private static RabbitMqTransportConfig liveConfig(String token) {
        RabbitMqTransportConfig base = RabbitMqTransportConfig.fromEnvironment();
        String name = "taskflow.live.e2e." + token;
        return new RabbitMqTransportConfig(
                base.host(),
                base.port(),
                base.username(),
                base.password(),
                base.virtualHost(),
                name + ".exchange",
                name,
                false,
                1,
                base.publisherConfirmTimeoutMillis(),
                true,
                name + ".dlx",
                name + ".dlq",
                "dead-letter",
                base.retryDelaysMillis()
        );
    }

    private static boolean liveTestEnabled() {
        if (Boolean.getBoolean(LIVE_TEST_PROPERTY)) {
            return true;
        }
        String enabled = System.getenv(LIVE_TEST_ENV);
        return "true".equalsIgnoreCase(enabled);
    }

    private static ConnectionFactory connectionFactory(RabbitMqTransportConfig config) {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(config.host());
        factory.setPort(config.port());
        factory.setUsername(config.username());
        factory.setPassword(config.password());
        factory.setVirtualHost(config.virtualHost());
        factory.setAutomaticRecoveryEnabled(false);
        return factory;
    }

    private static void cleanup(RabbitMqTransportConfig config,
                                RabbitMqTopology topology,
                                String peerId) throws Exception {
        for (TransportRoute route : TransportRoute.values()) {
            deleteQueue(config, topology.queueName(route));
            deleteQueue(config, topology.peerQueueName(route, peerId));
        }
        for (int retryStage = 1; retryStage <= topology.retryStageCount(); retryStage++) {
            deleteQueue(config, topology.retryQueueName(retryStage));
        }
        deleteQueue(config, topology.deadLetterQuarantineQueueName());
        deleteQueue(config, config.deadLetterQueueName());
        for (int retryStage = 1; retryStage <= topology.retryStageCount(); retryStage++) {
            deleteExchange(config, topology.retryExchangeName(retryStage));
        }
        if (!topology.quarantineExchangeName().equals(config.deadLetterExchangeName())) {
            deleteExchange(config, topology.quarantineExchangeName());
        }
        deleteExchange(config, config.exchangeName());
        deleteExchange(config, config.deadLetterExchangeName());
    }

    private static void deleteQueue(RabbitMqTransportConfig config, String queueName) {
        try (Connection connection = connectionFactory(config).newConnection("taskflow-rabbitmq-live-e2e-cleanup");
             Channel channel = connection.createChannel()) {
            channel.queueDelete(queueName);
        } catch (Exception ignored) {
        }
    }

    private static void deleteExchange(RabbitMqTransportConfig config, String exchangeName) {
        try (Connection connection = connectionFactory(config).newConnection("taskflow-rabbitmq-live-e2e-cleanup");
             Channel channel = connection.createChannel()) {
            channel.exchangeDelete(exchangeName);
        } catch (Exception ignored) {
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
        }
    }

    private static class ObservedSchedulerOutput implements SchedulerOutput {
        private final SchedulerOutput delegate;
        private final CountDownLatch jobResultSendCompleted;
        private final AtomicReference<Throwable> jobResultSendFailure;

        private ObservedSchedulerOutput(SchedulerOutput delegate,
                                        CountDownLatch jobResultSendCompleted,
                                        AtomicReference<Throwable> jobResultSendFailure) {
            this.delegate = delegate;
            this.jobResultSendCompleted = jobResultSendCompleted;
            this.jobResultSendFailure = jobResultSendFailure;
        }

        @Override
        public void sendTask(PeerInfo peer, TaskAssignMessage message) throws Exception {
            delegate.sendTask(peer, message);
        }

        @Override
        public boolean sendJobResult(String requesterNodeId, JobResultMessage message) throws Exception {
            try {
                boolean sent = delegate.sendJobResult(requesterNodeId, message);
                if (!sent) {
                    jobResultSendFailure.set(new AssertionError("RabbitMQ job-result publish returned false."));
                }
                return sent;
            } catch (Exception e) {
                jobResultSendFailure.set(e);
                throw e;
            } finally {
                jobResultSendCompleted.countDown();
            }
        }
    }

    private static final class BlockingFirstAssignmentOutput implements SchedulerOutput {
        private final SchedulerOutput delegate;
        private final CountDownLatch firstAssignmentPublished = new CountDownLatch(1);
        private final CountDownLatch releaseFirstAssignment = new CountDownLatch(1);
        private final AtomicBoolean first = new AtomicBoolean(true);

        private BlockingFirstAssignmentOutput(SchedulerOutput delegate) {
            this.delegate = delegate;
        }

        @Override
        public void sendTask(PeerInfo peer, TaskAssignMessage message) throws Exception {
            delegate.sendTask(peer, message);
            if (first.compareAndSet(true, false)) {
                firstAssignmentPublished.countDown();
                if (!releaseFirstAssignment.await(10L, TimeUnit.SECONDS)) {
                    throw new IllegalStateException(
                            "Timed out waiting to release the first assignment."
                    );
                }
            }
        }

        @Override
        public boolean sendJobResult(String requesterNodeId, JobResultMessage message)
                throws Exception {
            return delegate.sendJobResult(requesterNodeId, message);
        }

        private boolean awaitFirstAssignmentPublication() throws InterruptedException {
            return firstAssignmentPublished.await(10L, TimeUnit.SECONDS);
        }

        private void releaseFirstAssignment() {
            releaseFirstAssignment.countDown();
        }
    }

    private static class ObservedAcknowledgement implements TransportAcknowledgement {
        private final TransportAcknowledgement delegate;
        private final CountDownLatch settled;
        private final AtomicReference<Throwable> settlementFailure;

        private ObservedAcknowledgement(TransportAcknowledgement delegate,
                                        CountDownLatch settled,
                                        AtomicReference<Throwable> settlementFailure) {
            this.delegate = delegate;
            this.settled = settled;
            this.settlementFailure = settlementFailure;
        }

        @Override
        public void ack() throws Exception {
            settle(delegate::ack);
        }

        @Override
        public void requeue() throws Exception {
            settle(delegate::requeue);
        }

        @Override
        public void reject() throws Exception {
            settle(delegate::reject);
        }

        @Override
        public void defer() {
            delegate.defer();
        }

        private void settle(CheckedAssertion operation) throws Exception {
            try {
                operation.run();
            } catch (Exception e) {
                settlementFailure.set(e);
                throw e;
            } finally {
                settled.countDown();
            }
        }
    }

    private record ResultSettlement(int attemptNumber, String assignmentId, String disposition) {
    }

    private static class ResultDispositionAcknowledgement implements TransportAcknowledgement {
        private final TransportAcknowledgement delegate;
        private final int attemptNumber;
        private final String assignmentId;
        private final BlockingQueue<ResultSettlement> settlements;
        private final AtomicReference<Throwable> settlementFailure;

        private ResultDispositionAcknowledgement(TransportAcknowledgement delegate,
                                                 int attemptNumber,
                                                 String assignmentId,
                                                 BlockingQueue<ResultSettlement> settlements,
                                                 AtomicReference<Throwable> settlementFailure) {
            this.delegate = delegate;
            this.attemptNumber = attemptNumber;
            this.assignmentId = assignmentId;
            this.settlements = settlements;
            this.settlementFailure = settlementFailure;
        }

        @Override
        public void ack() throws Exception {
            settle("ACK", delegate::ack);
        }

        @Override
        public void requeue() throws Exception {
            settle("REQUEUE", delegate::requeue);
        }

        @Override
        public void reject() throws Exception {
            settle("REJECT", delegate::reject);
        }

        @Override
        public void defer() {
            delegate.defer();
        }

        private void settle(String disposition, CheckedAssertion operation) throws Exception {
            try {
                operation.run();
                settlements.add(new ResultSettlement(attemptNumber, assignmentId, disposition));
            } catch (Exception e) {
                settlementFailure.compareAndSet(null, e);
                throw e;
            }
        }
    }

    private static final class CloseBeforeAcknowledgement implements TransportAcknowledgement {
        private final TransportAcknowledgement delegate;
        private final AutoCloseable coordinatorTransport;
        private final CountDownLatch acknowledgementLost;
        private final AtomicReference<Throwable> closeFailure;
        private final AtomicReference<String> attemptedDisposition;
        private final AtomicBoolean closed = new AtomicBoolean();

        private CloseBeforeAcknowledgement(TransportAcknowledgement delegate,
                                           AutoCloseable coordinatorTransport,
                                           CountDownLatch acknowledgementLost,
                                           AtomicReference<Throwable> closeFailure,
                                           AtomicReference<String> attemptedDisposition) {
            this.delegate = delegate;
            this.coordinatorTransport = coordinatorTransport;
            this.acknowledgementLost = acknowledgementLost;
            this.closeFailure = closeFailure;
            this.attemptedDisposition = attemptedDisposition;
        }

        @Override
        public void ack() throws Exception {
            attemptedDisposition.compareAndSet(null, "ACK");
            closeBeforeBrokerSettlement();
        }

        @Override
        public void requeue() throws Exception {
            attemptedDisposition.compareAndSet(null, "REQUEUE");
            delegate.requeue();
        }

        @Override
        public void reject() throws Exception {
            attemptedDisposition.compareAndSet(null, "REJECT");
            delegate.reject();
        }

        @Override
        public void defer() {
            delegate.defer();
        }

        private void closeBeforeBrokerSettlement() throws Exception {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            try {
                coordinatorTransport.close();
            } catch (Exception e) {
                closeFailure.compareAndSet(null, e);
                throw e;
            } finally {
                acknowledgementLost.countDown();
            }
        }
    }

    private static final class FailFirstPublishedMarkDatabaseManager extends DatabaseManager {
        private final CountDownLatch firstPublishedMarkAttempted = new CountDownLatch(1);
        private final AtomicInteger publishedMarkAttempts = new AtomicInteger();

        private FailFirstPublishedMarkDatabaseManager(String dbPath) throws SQLException {
            super(dbPath);
        }

        @Override
        public boolean markBrokerOutboxPublished(long outboxId, long publishedAt) {
            int attempt = publishedMarkAttempts.incrementAndGet();
            firstPublishedMarkAttempted.countDown();
            if (attempt == 1) {
                return false;
            }
            return super.markBrokerOutboxPublished(outboxId, publishedAt);
        }

        private void awaitFirstPublishedMarkAttempt() throws InterruptedException {
            assertTrue(firstPublishedMarkAttempted.await(10, TimeUnit.SECONDS),
                    "Timed out waiting for the injected SQLite outbox sent-mark failure.");
        }

        private int publishedMarkAttempts() {
            return publishedMarkAttempts.get();
        }
    }
}
