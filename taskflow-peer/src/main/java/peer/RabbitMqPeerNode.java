package peer;

import client.ClientJobPlugin;
import client.ClientJobPlugins;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import peer.engine.AssignmentCacheConflictException;
import peer.engine.AssignmentCacheSnapshot;
import peer.engine.AssignmentExecution;
import peer.engine.CoalescingCapacityHeartbeat;
import peer.engine.ExecutorCapacityConfig;
import peer.engine.PeerExecutionEngine;
import protocol.JobResultMessage;
import protocol.JobIds;
import protocol.JobSubmitMessage;
import protocol.Message;
import protocol.PayloadLimits;
import protocol.PeerIdentity;
import protocol.RequesterIdentity;
import protocol.RequesterTokens;
import protocol.TaskAssignMessage;
import protocol.TaskResultMessage;
import transport.BrokerTransport;
import transport.ClassifiedDeliveryFailure;
import transport.DeliveryDisposition;
import transport.DeliveryFailureClassifier;
import transport.InboundTransportMessage;
import transport.OutboundTransportMessage;
import transport.TransportAcknowledgement;
import transport.TransportRoute;
import transport.TransientDeliveryException;
import transport.rabbitmq.RabbitMqDlqClient;
import transport.rabbitmq.RabbitMqRuntimeDefaults;
import transport.rabbitmq.RabbitMqRecoveryPolicy;
import transport.rabbitmq.RabbitMqTransport;
import transport.rabbitmq.RabbitMqTransportConfig;
import transport.rabbitmq.RabbitMqTransportConnector;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public class RabbitMqPeerNode {
    private static final Logger LOGGER = LoggerFactory.getLogger(RabbitMqPeerNode.class);

    /** One lost heartbeat must not end a task that has a limit of 60 seconds. */
    private static final long HEARTBEAT_INTERVAL_MILLIS = 20_000;
    private static final long JOB_RESULT_TIMEOUT_MINUTES = 15;

    public static void main(String[] args) throws Exception {
        if (RabbitMqDlqCommand.isCommand(args)) {
            runDlqCommand(args);
            return;
        }

        AtomicReference<Runnable> shutdownAction = new AtomicReference<>(() -> {
        });
        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> shutdownAction.get().run(), "rabbitmq-peer-shutdown")
        );
        try {
            run(args, shutdownAction);
        } finally {
            // Reached after a submission and after every failure. The RabbitMQ
            // threads would otherwise keep the program open without work.
            shutdownAction.get().run();
        }
    }

    private static void run(String[] args, AtomicReference<Runnable> shutdownAction) throws Exception {
        PayloadLimits.requireValidSettings();
        String nodeId = resolveNodeId();
        PeerExecutionEngine engine = new PeerExecutionEngine(nodeId);
        ExecutorCapacityConfig executorCapacity = engine.capacityConfig();
        // An assignment stays unacknowledged until its result is published, so a
        // smaller prefetch would leave accepted tasks waiting in RabbitMQ.
        RabbitMqTransportConfig transportConfig = RabbitMqTransportConfig.fromEnvironment()
                .withPrefetchAtLeast(executorCapacity.totalCapacityUnits());
        RabbitMqRecoveryPolicy recoveryPolicy = RabbitMqRecoveryPolicy.fromEnvironment();
        RabbitMqTransportConnector startupConnector =
                new RabbitMqTransportConnector(transportConfig, recoveryPolicy);
        shutdownAction.set(startupConnector::close);
        LOGGER.info(
                "event=peer_broker_startup_waiting peer_id={} host={} port={} "
                        + "connection_timeout_ms={} recovery_initial_delay_ms={} recovery_max_delay_ms={}",
                nodeId,
                transportConfig.host(),
                transportConfig.port(),
                recoveryPolicy.connectionTimeoutMillis(),
                recoveryPolicy.initialRetryDelayMillis(),
                recoveryPolicy.maxRetryDelayMillis()
        );
        RabbitMqTransport transport = startupConnector.connect();
        transport.declareTopology();

        BlockingQueue<ReceivedJobResult> jobResults = new LinkedBlockingQueue<>();
        LOGGER.info(
                "event=peer_processors_registered transport=rabbitmq peer_id={} task_types={} "
                        + "assignment_cache_max_entries={} assignment_cache_ttl_ms={} "
                        + "total_capacity_units={} max_concurrency_by_task_type={}",
                nodeId,
                engine.getRegisteredTaskTypes(),
                engine.assignmentCacheConfig().maxEntries(),
                engine.assignmentCacheConfig().ttlMillis(),
                executorCapacity.totalCapacityUnits(),
                executorCapacity.maxConcurrencyByTaskType()
        );

        transport.subscribePeer(TransportRoute.TASK_ASSIGN, nodeId,
                delivery -> handleTaskAssignment(nodeId, transport, engine, delivery));
        transport.subscribePeer(TransportRoute.JOB_RESULT, nodeId,
                delivery -> handleJobResult(jobResults, delivery));

        ScheduledExecutorService heartbeats = startHeartbeats(transport, nodeId, engine);
        AtomicBoolean shutdownStarted = new AtomicBoolean();
        Runnable peerShutdown = () -> {
            if (!shutdownStarted.compareAndSet(false, true)) {
                return;
            }
            engine.onCapacityChanged(() -> {
            });
            heartbeats.shutdownNow();
            engine.shutdown();
            try {
                transport.close();
            } catch (Exception closeError) {
                LOGGER.warn(
                        "event=rabbitmq_peer_shutdown_transport_close_failed peer_id={} error={}",
                        nodeId,
                        closeError.getMessage(),
                        closeError
                );
            }
        };
        shutdownAction.set(peerShutdown);
        RabbitMqTransport releasedTransport = startupConnector.releaseTransportOwnership();
        if (releasedTransport != transport) {
            throw new IllegalStateException("startup connector released an unexpected transport");
        }

        if (isSubmitCommand(args)) {
            Map<String, ClientJobPlugin> clientPlugins = ClientJobPlugins.byTaskType(ClientJobPlugins.discover());
            LOGGER.info("event=peer_client_plugins_registered task_types={}", clientPlugins.keySet());

            String jobId = submitJob(nodeId, transport, args, clientPlugins);
            waitForJobResult(jobId, jobResults, clientPlugins);
            return;
        }

        LOGGER.info("event=peer_consuming_assignments transport=rabbitmq peer_id={}", nodeId);
        Thread.currentThread().join();
    }

    static void handleTaskAssignment(String nodeId,
                                     BrokerTransport transport,
                                     PeerExecutionEngine engine,
                                     InboundTransportMessage delivery) throws Exception {
        Message message = delivery.message();
        if (!(message instanceof TaskAssignMessage task)) {
            settle(delivery.acknowledgement(), DeliveryDisposition.REJECT_INVALID);
            return;
        }
        if (!nodeId.equals(task.getNodeId())) {
            LOGGER.warn("event=task_assignment_ignored peer_id={} assigned_peer_id={}",
                    nodeId, task.getNodeId());
            settle(delivery.acknowledgement(), DeliveryDisposition.ACK_DUPLICATE_OR_STALE);
            return;
        }

        try {
            if (delivery.acknowledgement() != null) {
                delivery.acknowledgement().defer();
            }
            AssignmentExecution execution = engine.executeAssignment(task);
            logAssignmentCacheDecision(nodeId, task, execution, engine.assignmentCacheSnapshot());
            if (execution.disposition() == AssignmentExecution.Disposition.DUPLICATE_RUNNING) {
                settle(delivery.acknowledgement(), DeliveryDisposition.ACK_DUPLICATE_OR_STALE);
                return;
            }
            execution.resultFuture().whenComplete((result, failure) -> {
                if (failure != null) {
                    ClassifiedDeliveryFailure classified = DeliveryFailureClassifier.classify(failure);
                    LOGGER.warn("event=task_execution_future_failed peer_id={} task_id={} reason_code={} disposition={} error={}",
                            nodeId,
                            task.getTaskId(),
                            classified.reasonCode(),
                            classified.disposition(),
                            failure.getMessage(),
                            failure);
                    settleQuietly(
                            delivery.acknowledgement(),
                            classified.disposition(),
                            classified.reasonCode()
                    );
                    return;
                }
                try {
                    publishConfirmed(transport, new OutboundTransportMessage(
                            TransportRoute.TASK_RESULT,
                            result.getNodeId(),
                            result
                    ), "Task result publish was not confirmed for task " + task.getTaskId());
                    DeliveryDisposition disposition =
                            execution.disposition() == AssignmentExecution.Disposition.DUPLICATE_COMPLETED
                                    ? DeliveryDisposition.ACK_DUPLICATE_OR_STALE
                                    : DeliveryDisposition.ACK_SUCCESS;
                    settle(delivery.acknowledgement(), disposition);
                } catch (Exception publishError) {
                    ClassifiedDeliveryFailure classified = DeliveryFailureClassifier.classify(publishError);
                    LOGGER.warn("event=task_result_publish_failed peer_id={} task_id={} reason_code={} disposition={} error={}",
                            nodeId,
                            task.getTaskId(),
                            classified.reasonCode(),
                            classified.disposition(),
                            publishError.getMessage(),
                            publishError);
                    settleQuietly(
                            delivery.acknowledgement(),
                            classified.disposition(),
                            classified.reasonCode()
                    );
                }
            });
        } catch (AssignmentCacheConflictException conflict) {
            LOGGER.warn(
                    "event=task_assignment_cache_conflict peer_id={} task_id={} assignment_id={} error={}",
                    nodeId,
                    task.getTaskId(),
                    task.getAssignmentId(),
                    conflict.getMessage()
            );
            settle(
                    delivery.acknowledgement(),
                    DeliveryDisposition.QUARANTINE_POISON,
                    "assignment_cache_conflict"
            );
        } catch (Exception e) {
            ClassifiedDeliveryFailure classified = DeliveryFailureClassifier.classify(e);
            LOGGER.warn("event=task_assignment_handler_failed peer_id={} task_id={} reason_code={} disposition={} error={}",
                    nodeId,
                    task.getTaskId(),
                    classified.reasonCode(),
                    classified.disposition(),
                    e.getMessage(),
                    e);
            settle(
                    delivery.acknowledgement(),
                    classified.disposition(),
                    classified.reasonCode()
            );
        }
    }

    private static void logAssignmentCacheDecision(String nodeId,
                                                   TaskAssignMessage task,
                                                   AssignmentExecution execution,
                                                   AssignmentCacheSnapshot snapshot) {
        if (execution.disposition() == AssignmentExecution.Disposition.STARTED) {
            return;
        }
        LOGGER.info(
                "event=task_assignment_duplicate transport=rabbitmq peer_id={} task_id={} assignment_id={} "
                        + "disposition={} cache_size={} cache_evictions_total={}",
                nodeId,
                task.getTaskId(),
                task.getAssignmentId(),
                execution.disposition(),
                snapshot.size(),
                snapshot.evictionCount()
        );
    }

    private static void handleJobResult(BlockingQueue<ReceivedJobResult> jobResults,
                                        InboundTransportMessage delivery) throws Exception {
        Message message = delivery.message();
        if (!(message instanceof JobResultMessage result)) {
            settle(delivery.acknowledgement(), DeliveryDisposition.REJECT_INVALID);
            return;
        }
        if (delivery.acknowledgement() != null) {
            delivery.acknowledgement().defer();
        }
        if (!jobResults.offer(new ReceivedJobResult(result, delivery.acknowledgement()))) {
            settle(
                    delivery.acknowledgement(),
                    DeliveryDisposition.RETRY_TRANSIENT,
                    "requester_result_mailbox_full"
            );
            return;
        }
        LOGGER.info("event=job_result_received job_id={} success={}",
                result.getJobId(), result.isSuccessful());
    }

    private static ScheduledExecutorService startHeartbeats(RabbitMqTransport transport,
                                                            String nodeId,
                                                            PeerExecutionEngine engine) {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "rabbitmq-peer-heartbeat");
            thread.setDaemon(true);
            return thread;
        });
        Runnable heartbeat = () -> {
            try {
                publishConfirmed(transport, new OutboundTransportMessage(
                        TransportRoute.HEARTBEAT,
                        nodeId,
                        engine.capacityHeartbeat(Instant.now().toString())
                ), "Heartbeat publish was not confirmed");
            } catch (Exception e) {
                LOGGER.warn("event=rabbitmq_heartbeat_failed peer_id={} error={}",
                        nodeId, e.getMessage(), e);
            }
        };
        CoalescingCapacityHeartbeat immediateHeartbeat =
                new CoalescingCapacityHeartbeat(scheduler, heartbeat);
        engine.onCapacityChanged(immediateHeartbeat::request);
        heartbeat.run();
        scheduler.scheduleAtFixedRate(
                heartbeat,
                HEARTBEAT_INTERVAL_MILLIS,
                HEARTBEAT_INTERVAL_MILLIS,
                TimeUnit.MILLISECONDS
        );
        return scheduler;
    }

    static String submitJob(String nodeId,
                            BrokerTransport transport,
                            String[] args,
                            Map<String, ClientJobPlugin> clientPlugins) throws Exception {
        if (args.length < 4) {
            throw new IllegalArgumentException("""
                    Usage: peer.PeerNode submit <image|video|task-type> <target-format> <file> [file...]
                    Example: .\\mvnw.cmd -pl taskflow-peer exec:java -Dexec.args="submit image png sample.jpg"
                    """);
        }

        ClientJobPlugin plugin = resolveClientPlugin(args[1], clientPlugins);
        String taskType = plugin.taskType();
        String parameter = plugin.normalizeParameter(args[2]);
        List<Path> inputPaths = new java.util.ArrayList<>();
        for (int i = 3; i < args.length; i++) {
            inputPaths.add(Path.of(args[i]));
        }
        List<Object> payloads = plugin.buildPayloads(inputPaths, parameter);

        String jobId = JobIds.newJobId(nodeId);
        RequesterIdentity.Credentials identity = RequesterIdentity.newCredentials();
        String requesterToken = RequesterTokens.newToken();
        String time = Instant.now().toString();
        String signature = RequesterIdentity.signJobSubmit(
                identity.privateKey(),
                nodeId,
                time,
                jobId,
                taskType,
                parameter,
                requesterToken
        );
        JobSubmitMessage message = new JobSubmitMessage(
                nodeId,
                time,
                jobId,
                taskType,
                payloads,
                parameter,
                requesterToken,
                identity.publicKey(),
                signature
        );
        publishConfirmed(
                transport,
                new OutboundTransportMessage(TransportRoute.JOB_SUBMIT, nodeId, message),
                "Job submit publish was not confirmed for job " + jobId
        );
        LOGGER.info("event=job_submitted transport=rabbitmq job_id={} peer_id={}", jobId, nodeId);
        return jobId;
    }

    static void publishConfirmed(BrokerTransport transport,
                                 OutboundTransportMessage message,
                                 String failureMessage) throws Exception {
        if (!transport.publish(message)) {
            throw new TransientDeliveryException("broker_publish_not_confirmed", failureMessage, null);
        }
    }

    private static void waitForJobResult(String jobId,
                                         BlockingQueue<ReceivedJobResult> jobResults,
                                         Map<String, ClientJobPlugin> clientPlugins) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(JOB_RESULT_TIMEOUT_MINUTES);
        while (System.nanoTime() < deadline) {
            long remaining = deadline - System.nanoTime();
            ReceivedJobResult received = jobResults.poll(remaining, TimeUnit.NANOSECONDS);
            if (received == null) {
                break;
            }
            JobResultMessage result = received.result();
            if (!jobId.equals(result.getJobId())) {
                settle(received.acknowledgement(), DeliveryDisposition.ACK_DUPLICATE_OR_STALE);
                continue;
            }
            if (!result.isSuccessful()) {
                LOGGER.error("event=job_failed job_id={} error={}", jobId, result.getErrorMessage());
                settle(received.acknowledgement(), DeliveryDisposition.ACK_SUCCESS);
                throw new IllegalStateException("Job " + jobId + " failed: " + result.getErrorMessage());
            }
            try {
                Path outputDir = writeJobResults(result, clientPlugins);
                settle(received.acknowledgement(), DeliveryDisposition.ACK_SUCCESS);
                LOGGER.info("event=job_completed job_id={} output_dir={}", jobId, outputDir);
                return;
            } catch (Exception saveError) {
                ClassifiedDeliveryFailure classified = DeliveryFailureClassifier.classify(saveError);
                settle(
                        received.acknowledgement(),
                        classified.disposition(),
                        classified.reasonCode()
                );
                throw saveError;
            }
        }
        throw new IllegalStateException("Timed out waiting for JOB_RESULT for " + jobId);
    }

    static Path writeJobResults(JobResultMessage result,
                                Map<String, ClientJobPlugin> clientPlugins) throws Exception {
        Path outputDir = Path.of("target", "rabbitmq-results", result.getJobId());
        ClientJobPlugin plugin = resolveClientPlugin(result.getTaskType(), clientPlugins);
        plugin.handleResult(result, outputDir);
        return outputDir;
    }

    private static ClientJobPlugin resolveClientPlugin(String rawTaskType,
                                                       Map<String, ClientJobPlugin> clientPlugins) {
        String taskType = normalizeTaskType(rawTaskType);
        ClientJobPlugin plugin = clientPlugins.get(taskType);
        if (plugin == null) {
            throw new IllegalArgumentException(
                    "No client job plugin found for task type '" + rawTaskType
                            + "'. Available task types: " + clientPlugins.keySet());
        }
        return plugin;
    }

    private static String normalizeTaskType(String raw) {
        String value = raw.trim().toUpperCase(Locale.ROOT);
        return switch (value) {
            case "IMAGE", "IMAGE_CONVERSION" -> "IMAGE_CONVERSION";
            case "VIDEO", "VIDEO_TRANSCODING" -> "VIDEO_TRANSCODING";
            case "TEXT", "TEXT_ANALYSIS" -> "TEXT_ANALYSIS";
            default -> value;
        };
    }

    private static String resolveNodeId() {
        return PeerIdentity.configuredOrGenerated(RabbitMqRuntimeDefaults.PEER_ID_PREFIX);
    }

    private static boolean isSubmitCommand(String[] args) {
        return args.length > 0 && "submit".equalsIgnoreCase(args[0]);
    }

    private static void runDlqCommand(String[] args) throws Exception {
        try (RabbitMqDlqClient dlqClient = new RabbitMqDlqClient(RabbitMqTransportConfig.fromEnvironment())) {
            dlqClient.declareTopology();
            RabbitMqDlqCommand.run(dlqClient, args, System.out);
        }
    }

    private static void settle(TransportAcknowledgement acknowledgement,
                               DeliveryDisposition disposition) throws Exception {
        settle(acknowledgement, disposition, disposition.name().toLowerCase(Locale.ROOT));
    }

    private static void settle(TransportAcknowledgement acknowledgement,
                               DeliveryDisposition disposition,
                               String reasonCode) throws Exception {
        if (acknowledgement != null) {
            acknowledgement.settle(disposition, reasonCode);
        }
    }

    private static void settleQuietly(TransportAcknowledgement acknowledgement,
                                      DeliveryDisposition disposition,
                                      String reasonCode) {
        try {
            settle(acknowledgement, disposition, reasonCode);
        } catch (Exception settlementError) {
            if (settlementError instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            LOGGER.warn("event=rabbitmq_delivery_settlement_failed disposition={} reason_code={} error={}",
                    disposition, reasonCode, settlementError.getMessage(), settlementError);
        }
    }

    private record ReceivedJobResult(JobResultMessage result, TransportAcknowledgement acknowledgement) {
    }
}
