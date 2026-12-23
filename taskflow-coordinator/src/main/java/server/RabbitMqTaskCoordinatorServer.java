package server;

import objectstore.ObjectStore;
import objectstore.ObjectStoreException;
import objectstore.ObjectStores;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import protocol.Message;
import protocol.MessageValidator;
import protocol.PayloadLimits;
import protocol.PeerIdentity;
import protocol.PeerDisconnectedMessage;
import protocol.PongMessage;
import server.db.DatabaseManager;
import server.db.BrokerOutboxStore;
import server.health.CoordinatorHealth;
import server.health.CoordinatorReadinessProbe;
import server.model.MessageEnvelope;
import server.monitor.PeerLivenessMonitor;
import server.metrics.CoordinatorOperationsEndpoint;
import server.metrics.CoordinatorMetricsCollector;
import server.metrics.MetricsEndpointConfig;
import server.objectstore.OrphanOutputGc;
import server.objectstore.OrphanOutputGcConfig;
import server.rabbitmq.RabbitMqOutboxReplayer;
import server.rabbitmq.RabbitMqSchedulerOutput;
import server.registry.InMemoryPeerRegistry;
import server.registry.PeerInfo;
import server.registry.PeerRegistry;
import server.registry.PeerTransport;
import server.retention.HistoryCleaner;
import server.runtime.AssignmentIdGenerator;
import server.runtime.SystemTaskFlowClock;
import server.runtime.TaskFlowClock;
import server.runtime.UuidAssignmentIdGenerator;
import server.scheduler.SchedulerConfig;
import server.scheduler.SchedulerMailbox;
import server.scheduler.TaskScheduler;
import transport.DeliveryDisposition;
import transport.InboundTransportMessage;
import transport.TransportRoute;
import transport.rabbitmq.RabbitMqTransport;
import transport.rabbitmq.RabbitMqTransportConfig;
import transport.rabbitmq.RabbitMqRecoveryPolicy;
import transport.rabbitmq.RabbitMqTransportConnector;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

public class RabbitMqTaskCoordinatorServer {
    private static final Logger LOGGER = LoggerFactory.getLogger(RabbitMqTaskCoordinatorServer.class);

    private static final long HEARTBEAT_TIMEOUT_MILLIS = 90_000;

    public static void main(String[] args) throws InterruptedException {
        AtomicReference<Runnable> shutdownAction = new AtomicReference<>(() -> {
        });
        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> shutdownAction.get().run(), "rabbitmq-coordinator-shutdown")
        );
        try {
            start(shutdownAction);
        } catch (Throwable failure) {
            // The status page and the RabbitMQ threads would otherwise keep the
            // program open without a scheduler.
            throw abortStartup(shutdownAction.get(), failure);
        }
        Thread.currentThread().join();
    }

    private static void start(AtomicReference<Runnable> shutdownAction) throws Exception {
        // These settings can stop the start, so they are read before anything runs.
        MetricsEndpointConfig metricsConfig = MetricsEndpointConfig.fromRuntime();
        RabbitMqTransportConfig transportConfig = RabbitMqTransportConfig.fromEnvironment();
        RabbitMqRecoveryPolicy recoveryPolicy = RabbitMqRecoveryPolicy.fromEnvironment();
        SchedulerConfig schedulerConfig = SchedulerConfig.fromRuntime();
        PayloadLimits.requireValidSettings();

        RabbitMqTransportConnector startupConnector =
                new RabbitMqTransportConnector(transportConfig, recoveryPolicy);
        CoordinatorHealth coordinatorHealth = new CoordinatorHealth();
        CoordinatorOperationsEndpoint operationsEndpoint =
                new CoordinatorOperationsEndpoint(metricsConfig, coordinatorHealth);
        shutdownAction.set(() -> {
            operationsEndpoint.close();
            startupConnector.close();
        });
        operationsEndpoint.start();

        LOGGER.info(
                "event=coordinator_broker_startup_waiting host={} port={} "
                        + "connection_timeout_ms={} recovery_initial_delay_ms={} recovery_max_delay_ms={}",
                transportConfig.host(),
                transportConfig.port(),
                recoveryPolicy.connectionTimeoutMillis(),
                recoveryPolicy.initialRetryDelayMillis(),
                recoveryPolicy.maxRetryDelayMillis()
        );
        RabbitMqTransport transport = startupConnector.connect();
        transport.declareTopology();

        TaskFlowClock clock = SystemTaskFlowClock.INSTANCE;
        AssignmentIdGenerator assignmentIdGenerator = UuidAssignmentIdGenerator.INSTANCE;
        BlockingQueue<MessageEnvelope> inboundMailbox = SchedulerMailbox.create(schedulerConfig);
        SchedulerMailbox.BrokerIngress brokerIngress = SchedulerMailbox.brokerIngress(inboundMailbox);

        long recoveryStartedAt = clock.nowEpochMillis();
        RecoveredDatabase recovered = openRecoveredDatabase(
                DatabaseManager::new,
                database -> CoordinatorStartupRecovery.recoverPersistedJobs(
                        database,
                        clock,
                        assignmentIdGenerator
                )
        );
        DatabaseManager db = recovered.database();
        CoordinatorStartupRecovery.RecoveryResult recovery = recovered.recovery();
        long recoveryDurationMillis = Math.max(0L, clock.nowEpochMillis() - recoveryStartedAt);

        PeerRegistry registry = new InMemoryPeerRegistry(db);
        RabbitMqSchedulerOutput schedulerOutput = new RabbitMqSchedulerOutput(transport);
        TaskScheduler schedulerLogic = new TaskScheduler(
                inboundMailbox,
                registry,
                db,
                schedulerOutput,
                schedulerConfig,
                clock,
                assignmentIdGenerator,
                coordinatorHealth::readyForNewJobs
        );
        schedulerLogic.recordRecoveryDuration(recoveryDurationMillis);
        schedulerLogic.restoreJobs(
                recovery.resumedJobs(),
                recovery.requesterTokenHashes(),
                recovery.requesterIdentityKeys()
        );
        refreshPendingOutboxPressure(schedulerLogic, db);
        RabbitMqOutboxReplayer outboxReplayer = new RabbitMqOutboxReplayer(
                db,
                schedulerOutput,
                schedulerConfig.schedulerOutboxBatchSize(),
                () -> refreshPendingOutboxPressure(schedulerLogic, db)
        );
        OrphanOutputGc orphanOutputGc = createOrphanOutputGc(db, clock);
        HistoryCleaner historyCleaner = createHistoryCleaner(db, clock);
        operationsEndpoint.installMetricsCollector(new CoordinatorMetricsCollector(
                schedulerLogic,
                transport,
                db,
                orphanOutputGc,
                clock
        ));
        Thread schedulerThread = new Thread(schedulerLogic, "rabbitmq-task-scheduler");
        PeerLivenessMonitor monitor = new PeerLivenessMonitor(
                registry,
                HEARTBEAT_TIMEOUT_MILLIS,
                peer -> enqueuePeerUnavailable(
                        inboundMailbox,
                        schedulerLogic,
                        peer,
                        "heartbeat_timeout"
                )
        );

        String jobSubmitConsumerTag = transport.subscribe(
                TransportRoute.JOB_SUBMIT,
                schedulerLogic.getOverloadSnapshot().jobSubmitPrefetch(),
                delivery -> enqueueForScheduler(brokerIngress, schedulerLogic, delivery)
        );
        String taskResultConsumerTag =
                subscribeTaskResults(transport, brokerIngress, schedulerLogic);
        String heartbeatConsumerTag = transport.subscribe(TransportRoute.HEARTBEAT,
                delivery -> handleHeartbeat(
                        registry,
                        schedulerConfig,
                        schedulerLogic,
                        delivery
                ));

        RabbitMqCoordinatorShutdown shutdown = new RabbitMqCoordinatorShutdown(
                brokerIngress::stopIntake,
                transport,
                List.of(jobSubmitConsumerTag, taskResultConsumerTag, heartbeatConsumerTag),
                monitor::shutdown,
                operationsEndpoint,
                orphanOutputGc,
                historyCleaner,
                outboxReplayer,
                schedulerLogic::requestShutdownAfterDrain,
                schedulerThread,
                db
        );
        shutdownAction.set(shutdown);
        RabbitMqTransport releasedTransport = startupConnector.releaseTransportOwnership();
        if (releasedTransport != transport) {
            throw new IllegalStateException("startup connector released an unexpected transport");
        }

        monitor.start();
        coordinatorHealth.activate(
                schedulerThread::isAlive,
                new CoordinatorReadinessProbe(
                        db,
                        transport,
                        schedulerLogic,
                        registry,
                        schedulerConfig
                )
        );
        schedulerThread.start();
        if (orphanOutputGc != null) {
            orphanOutputGc.start();
        }
        if (historyCleaner != null) {
            historyCleaner.start();
        }
        outboxReplayer.start();
        LOGGER.info("event=coordinator_started transport=rabbitmq");
    }

    record RecoveredDatabase(DatabaseManager database,
                             CoordinatorStartupRecovery.RecoveryResult recovery) {
    }

    /**
     * Returns an open database only after every unfinished job was read and
     * reconciled. A failure closes the opened database before it is reported.
     */
    static RecoveredDatabase openRecoveredDatabase(
            Callable<DatabaseManager> databaseFactory,
            Function<DatabaseManager, CoordinatorStartupRecovery.RecoveryResult> recovery
    ) {
        DatabaseManager database = null;
        CoordinatorStartupRecovery.RecoveryResult result;
        try {
            database = Objects.requireNonNull(databaseFactory.call(), "database");
            LOGGER.info("event=database_initialized path={}", DatabaseManager.DB_PATH);
            result = Objects.requireNonNull(recovery.apply(database), "recovery");
        } catch (Exception e) {
            if (database != null) {
                database.close();
            }
            LOGGER.error("event=database_unavailable path={} error={}",
                    DatabaseManager.DB_PATH, e.getMessage(), e);
            throw new IllegalStateException("The coordinator database could not be opened and recovered.", e);
        }
        if (!result.successful()) {
            database.close();
            LOGGER.error("event=database_disabled path={} reason=startup_reconciliation_failed",
                    DatabaseManager.DB_PATH);
            throw new IllegalStateException("Startup recovery could not reconcile every unfinished job.");
        }
        return new RecoveredDatabase(database, result);
    }

    /** Releases the resources startup owns so far and keeps the original cause. */
    static IllegalStateException abortStartup(Runnable shutdownAction, Throwable cause) {
        String reason = RabbitMqTransportConnector.withReason(cause).toString();
        LOGGER.error("event=coordinator_startup_failed error={}", reason);
        IllegalStateException failure = new IllegalStateException(
                "The coordinator could not start: " + reason,
                cause
        );
        try {
            shutdownAction.run();
        } catch (RuntimeException shutdownFailure) {
            failure.addSuppressed(shutdownFailure);
        }
        return failure;
    }

    private static OrphanOutputGc createOrphanOutputGc(
            DatabaseManager database,
            TaskFlowClock clock
    ) {
        OrphanOutputGcConfig config;
        try {
            config = OrphanOutputGcConfig.fromRuntime();
        } catch (RuntimeException e) {
            LOGGER.warn(
                    "event=orphan_output_gc_disabled reason=invalid_configuration error={}",
                    e.getMessage()
            );
            return null;
        }
        if (!config.enabled()) {
            LOGGER.info("event=orphan_output_gc_disabled reason=configuration");
            return null;
        }

        ObjectStore objectStore;
        try {
            objectStore = ObjectStores.open();
        } catch (ObjectStoreException e) {
            LOGGER.warn(
                    "event=orphan_output_gc_disabled reason=object_store_configuration "
                            + "failure_reason={} error={}",
                    e.reason(),
                    e.getMessage()
            );
            return null;
        }
        LOGGER.info(
                "event=orphan_output_gc_configured safety_window_ms={} interval_ms={} "
                        + "batch_size={}",
                config.safetyWindowMillis(),
                config.intervalMillis(),
                config.batchSize()
        );
        return new OrphanOutputGc(objectStore, database, config, clock);
    }

    private static HistoryCleaner createHistoryCleaner(
            DatabaseManager database,
            TaskFlowClock clock
    ) {
        long retentionMillis;
        try {
            retentionMillis = HistoryCleaner.retentionMillisFromRuntime();
        } catch (RuntimeException e) {
            LOGGER.warn(
                    "event=history_cleanup_disabled reason=invalid_configuration error={}",
                    e.getMessage()
            );
            return null;
        }
        if (retentionMillis == HistoryCleaner.KEEP_EVERYTHING) {
            LOGGER.info("event=history_cleanup_disabled reason=configuration");
            return null;
        }
        LOGGER.info("event=history_cleanup_configured retention_ms={}", retentionMillis);
        return new HistoryCleaner(database, retentionMillis, clock);
    }

    /**
     * Takes only as many results as the mailbox has room for. The others wait in
     * RabbitMQ, which is faster than being refused and sent through a retry delay.
     */
    static String subscribeTaskResults(RabbitMqTransport transport,
                                       SchedulerMailbox.BrokerIngress brokerIngress,
                                       TaskScheduler scheduler) throws Exception {
        return transport.subscribe(
                TransportRoute.TASK_RESULT,
                brokerIngress.depthSnapshot().taskResultCapacity(),
                delivery -> enqueueForScheduler(brokerIngress, scheduler, delivery)
        );
    }

    private static void enqueueForScheduler(SchedulerMailbox.BrokerIngress brokerIngress,
                                            TaskScheduler scheduler,
                                            InboundTransportMessage delivery) throws Exception {
        try {
            SchedulerMailbox.BrokerOfferOutcome outcome = brokerIngress.offer(delivery);
            if (outcome == SchedulerMailbox.BrokerOfferOutcome.MAILBOX_FULL_RETRY) {
                SchedulerMailbox.DepthSnapshot depth = brokerIngress.depthSnapshot();
                LOGGER.warn("event=scheduler_ingress_retry_requested reason=mailbox_full route={} from_node_id={} queue_depth={} submission_depth={} submission_limit={} task_result_depth={} task_result_limit={}",
                        delivery.route(),
                        delivery.fromNodeId(),
                        brokerIngress.queueDepth(),
                        depth.submissionDepth(),
                        depth.submissionCapacity(),
                        depth.taskResultDepth(),
                        depth.taskResultCapacity());
            } else if (outcome == SchedulerMailbox.BrokerOfferOutcome.INTAKE_STOPPED_UNACKNOWLEDGED) {
                LOGGER.info("event=scheduler_ingress_stopped route={} from_node_id={} action=broker_requeue_on_transport_close",
                        delivery.route(),
                        delivery.fromNodeId());
            }
        } finally {
            scheduler.refreshMailboxPressure();
        }
    }

    private static void enqueuePeerUnavailable(BlockingQueue<MessageEnvelope> inboundMailbox,
                                               TaskScheduler scheduler,
                                               PeerInfo peer,
                                               String reason) {
        if (peer == null) {
            return;
        }
        boolean queued = SchedulerMailbox.offer(inboundMailbox, new MessageEnvelope(
                new PeerDisconnectedMessage(peer.getNodeId(), Instant.now().toString(), reason),
                peer.getNodeId()
        ));
        if (!queued) {
            LOGGER.error("event=peer_unavailable_event_dropped peer_id={} reason={}", peer.getNodeId(), reason);
        }
        scheduler.refreshMailboxPressure();
    }

    private static void refreshPendingOutboxPressure(TaskScheduler scheduler,
                                                     BrokerOutboxStore outboxStore) {
        BrokerOutboxStore.PendingOutboxCount observed;
        try {
            observed = outboxStore.countPendingBrokerOutbox();
        } catch (RuntimeException e) {
            scheduler.refreshPendingOutboxPressure(0L, false);
            LOGGER.error(
                    "event=scheduler_overload_outbox_count_failed error={}",
                    e.getMessage(),
                    e
            );
            return;
        }
        if (observed == null || !observed.counted()) {
            scheduler.refreshPendingOutboxPressure(0L, false);
            return;
        }
        scheduler.refreshPendingOutboxPressure(observed.count(), true);
    }

    private static void handleHeartbeat(PeerRegistry registry,
                                        SchedulerConfig schedulerConfig,
                                        TaskScheduler scheduler,
                                        InboundTransportMessage delivery) throws Exception {
        Message message = delivery.message();
        if (!(message instanceof PongMessage pong)) {
            settle(delivery, DeliveryDisposition.REJECT_INVALID, "heartbeat_message_type_invalid");
            return;
        }
        MessageValidator.validate(pong);
        String envelopePeerId = delivery.fromNodeId();
        String messagePeerId = message.getNodeId();
        if (envelopePeerId != null
                && !envelopePeerId.isBlank()
                && messagePeerId != null
                && !messagePeerId.isBlank()
                && !PeerIdentity.require(envelopePeerId).equals(PeerIdentity.require(messagePeerId))) {
            LOGGER.warn("event=rabbitmq_heartbeat_identity_mismatch envelope_peer_id={} message_peer_id={}",
                    envelopePeerId, messagePeerId);
            settle(delivery, DeliveryDisposition.REJECT_INVALID, "heartbeat_identity_mismatch");
            return;
        }
        String peerNodeId = envelopePeerId == null || envelopePeerId.isBlank()
                ? messagePeerId
                : envelopePeerId;
        if (peerNodeId == null || peerNodeId.isBlank()) {
            settle(delivery, DeliveryDisposition.REJECT_INVALID, "heartbeat_peer_id_missing");
            return;
        }
        peerNodeId = PeerIdentity.require(peerNodeId);

        long capacityVersion = registry.capacityAvailabilityVersion();
        PeerInfo peer = registry.get(peerNodeId);
        if (peer == null) {
            registry.registerIfAbsent(
                    peerNodeId,
                    new PeerInfo(peerNodeId, schedulerConfig, List.of(), PeerTransport.RABBITMQ));
        }
        PeerInfo.CapacitySnapshotOutcome snapshotOutcome =
                registry.updateHeartbeat(peerNodeId, pong);
        if (registry.capacityAvailabilityVersion() != capacityVersion) {
            scheduler.requestSchedulingRecheck();
        }
        if (snapshotOutcome == PeerInfo.CapacitySnapshotOutcome.INSTANCE_CONFLICT) {
            settle(
                    delivery,
                    DeliveryDisposition.ACK_DUPLICATE_OR_STALE,
                    "executor_instance_conflict"
            );
            return;
        }
        String reasonCode = switch (snapshotOutcome) {
            case ACCEPTED -> "capacity_snapshot_accepted";
            case STALE -> "capacity_snapshot_stale";
            case INCOMPATIBLE -> "capacity_protocol_unsupported";
            case INSTANCE_CONFLICT -> throw new IllegalStateException("Handled above.");
        };
        settle(delivery, DeliveryDisposition.ACK_SUCCESS, reasonCode);
    }

    private static void settle(InboundTransportMessage delivery,
                               DeliveryDisposition disposition,
                               String reasonCode) throws Exception {
        if (delivery.acknowledgement() != null) {
            delivery.acknowledgement().settle(disposition, reasonCode);
        }
    }
}
