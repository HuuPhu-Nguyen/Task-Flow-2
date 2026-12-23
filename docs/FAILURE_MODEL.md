# Failure Model

This document defines TaskFlow's required recovery behavior for the
single-coordinator scope in Phases 0–8. It is a failure contract, not proof that
every row is implemented today. The authoritative invariants and evidence
status remain in [Guarantees and non-goals](GUARANTEES.md). The required-test
catalog below assigns every planned test to a concrete fixing-queue task no
later than Phase 7.

The [task and job state machine](STATE_MACHINE.md) supplies the transition IDs
and exact durable/in-memory/outbox effects referenced by these crash windows.

The matrix uses these evidence labels:

- **Existing** — the linked automated test runs on the current baseline and
  directly exercises the stated behavior.
- **Partial** — linked current evidence covers only part of the window; the
  linked stable planned test must close the named gap.
- **Planned** — the behavior belongs to a linked task in Phase 7 or earlier and
  is not a current runtime guarantee.

“Durable state” includes committed SQLite rows, RabbitMQ-held messages and
delivery metadata, and MinIO/S3 objects after Phase 5. Process memory is never
treated as durable. “Duplicate allowed?” distinguishes permitted at-least-once
delivery or execution from authoritative state: duplicate delivery and
execution may be allowed, but a second authoritative task result is never
allowed. Recovery progress is subject to I10's assumptions, including restored
SQLite and RabbitMQ availability, a compatible executor participant, and
terminating or timed-out plugin execution.

Every accepted task type has a paired retry-safety declaration. `PURE`,
`IDEMPOTENT`, and correctly implemented `REQUIRES_IDEMPOTENCY_KEY` processors
remain subject to the duplicate windows below. A new `UNSAFE_TO_RETRY` job is
rejected before J0 while task retries are configured; the current scheduler
requires a positive retry value. This admission check prevents knowingly unsafe
retry-capable work from entering the state machine, but declarations cannot
make an external side effect transactional with SQLite or RabbitMQ.

Malformed plugin-owned result data is rejected before the coordinator calls
the authoritative result store. The current assignment remains durable and
can later expire or receive a valid result; the malformed delivery is rejected
without requeue. This combines the family-neutral
[`PluginContractTest#resultValidationAcceptsValidAndRejectsMalformedResults`](../taskflow-spi/src/test/java/plugin/PluginContractTest.java)
with the shared
[`DeliveryFailureClassifierTest#everyExceptionCategoryMapsToOneDisposition`](../taskflow-spi/src/test/java/transport/DeliveryFailureClassifierTest.java).
It does not alter the crash windows below or claim that plugin payload
validation verifies arbitrary external side effects.

## Failure-window matrix

| Failure window | Durable state before failure | Expected recovery | Duplicate allowed? | Required test |
|---|---|---|---|---|
| 1. Job persisted; submitter does not observe acceptance. | The SQLite job, task, requester-ownership, and canonical request-hash rows have committed. The submitter has no durable coordinator acknowledgement. | The requester may resubmit the same requester identity, `jobId`, and canonical request. SQLite uniqueness plus the persisted request hash returns/replays the existing status or terminal result without creating tasks. A hash mismatch is an idempotency-key conflict. Request replay state is the persisted job and request hash. TaskFlow performs no hidden automatic submission loop; each explicit requester call ends with a response or transport failure, and no further replay occurs after a permanent conflict. | Submission delivery: **yes**. A second job or task set: **no**. | **Existing process-kill and deterministic restart evidence:** [`CrashWindowMatrixTest#acceptedJobSurvivesLostAcceptanceResponse`](../taskflow-coordinator/src/test/java/server/CrashWindowMatrixTest.java) and [`DuplicateSubmissionIntegrationTest#lostAcceptanceResponseReplaysAcceptedJob`](../taskflow-coordinator/src/test/java/server/DuplicateSubmissionIntegrationTest.java), backed by typed/concurrent SQLite tests. |
| 2. Job and tasks persisted; coordinator crashes before dispatch. | The SQLite job and all task rows have committed; tasks are `PENDING`. No assignment generation or assignment outbox row exists. | Startup recovery reconstructs the job from SQLite, indexes its pending tasks, and later creates an assignment only through the atomic assignment transaction. No client resubmission is required. The recovery load is all-or-failure: it is not paged, runs one task query per job, and installs no partial projection. If SQLite initialization or recovery fails, coordinator startup stops before the scheduler and consumers become operational, and the unread jobs stay unchanged for the next start. | Later task execution remains at least once: **yes**. Duplicate durable job/task creation: **no**. | **Existing:** [`CoordinatorStartupRecoveryTest#resumesRunningJobsWithPersistedPendingPayloads`](../taskflow-coordinator/src/test/java/server/CoordinatorStartupRecoveryTest.java) and reusable [`PersistenceContractTest#acceptedJobSurvivesCoordinatorRestart`](../taskflow-core/src/test/java/server/db/PersistenceContractTest.java). An unreadable store is covered by [`DatabaseManagerTest#recoveryLoadClassifiesNestedTaskReadFailureWithoutReturningPartialSuccess`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), [`CoordinatorStartupRecoveryTest#storageFailureIsNotSuccessfulEmptyRecovery`](../taskflow-coordinator/src/test/java/server/CoordinatorStartupRecoveryTest.java), and [`RabbitMqTaskCoordinatorServerStartupTest#unsuccessfulRecoveryClosesDatabaseAndAbortsDurableStartup`](../taskflow-coordinator/src/test/java/server/RabbitMqTaskCoordinatorServerStartupTest.java). |
| 3. Assignment and outbox row committed; publish not attempted. | In one SQLite transaction the task is `ASSIGNED`, the current attempt number, assignment ID, worker ID, lease, and attempt-audit row are stored, and the exact serialized `TASK_ASSIGN` outbox row is `PENDING`. | Startup or periodic outbox replay publishes that stored message without generating a new assignment identity. Replay state and attempt metadata remain in SQLite; each cycle loads at most the configured outbox batch. Publication of this row stops after a confirmed, routable publish marks it sent, or pauses when the coordinator shuts down. Transient broker outage never deletes the committed intent. | Assignment publication or execution: **yes** if broker acceptance was uncertain. A second assignment generation from publication retry: **no**. A second authoritative result: **no**. | **Existing process-kill and mechanism evidence:** [`CrashWindowMatrixTest#assignmentCommitBeforePublishReplaysExactIdentity`](../taskflow-coordinator/src/test/java/server/CrashWindowMatrixTest.java), [`DatabaseManagerTest#assignmentCommitBeforePublishLeavesOneDurableIdentityAndPendingOutbox`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), [`DatabaseManagerTest#repeatedTypedAssignmentCommitReturnsExactDurableProjectionAndOutbox`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), [`DatabaseManagerTest#concurrentAssignmentCallsCreateOnlyOneGenerationAndOutbox`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), [`RabbitMqOutboxReplayerTest#replayPublishesOriginalDatabaseCommittedAssignmentIdentity`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqOutboxReplayerTest.java), [`RabbitMqCoordinatorLiveIntegrationTest#connectionLossDuringWorkerAssignmentPublishLeavesOutboxReplayable`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqCoordinatorLiveIntegrationTest.java), and [`RabbitMqCoordinatorLiveIntegrationTest#unroutableWorkerAssignmentLeavesOutboxReplayable`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqCoordinatorLiveIntegrationTest.java). |
| 4. Assignment published; outbox row not marked published. | RabbitMQ has accepted the assignment, while SQLite still contains the same `PENDING` outbox row and current assignment identity. | The coordinator must treat publish outcome as uncertain and replay the exact stored envelope. The executor deduplicates by assignment ID when possible; SQLite fences every result by current task state, attempt number, assignment ID, and worker ID. The SQLite outbox schedule/batch owns replay and stops for that row only after sent marking succeeds; coordinator shutdown merely pauses it. | Assignment delivery and possibly execution: **yes**. A new assignment generation or second authoritative result: **no**. | **Existing process-kill and broker/SQLite fault evidence:** [`CrashWindowMatrixTest#publishedAssignmentRemainsReplayableUntilMarked`](../taskflow-coordinator/src/test/java/server/CrashWindowMatrixTest.java), [`RabbitMqCoordinatorLiveIntegrationTest#outboxMarkFailureReplaysDuplicateAssignmentWithoutDuplicateAcceptedResult`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqCoordinatorLiveIntegrationTest.java), and [`RabbitMqOutboxReplayerTest#failedSentMarkLeavesConfirmedMessagePendingForIdenticalReplay`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqOutboxReplayerTest.java). |
| 5. Worker receives duplicate assignment delivery. | SQLite retains one current assignment. RabbitMQ may hold more than one delivery of its envelope. The executor's assignment-ID cache is bounded and in memory, so it is an optimization rather than authority. | While the assignment is running, the executor acknowledges the duplicate without starting another invocation. If a cached result exists, it republishes the identical result. After cache eviction or executor restart, re-execution is permitted; coordinator fencing still limits authoritative commitment to one result. Cache entries stop participating after configurable TTL/size eviction. | Delivery: **yes**. Execution after cache loss: **yes**. Concurrent execution while cached as running: **no**. Second authoritative result: **no**. | **Existing mechanism:** [`WorkerAssignmentDeduplicationIntegrationTest#duplicateRunningAssignmentExecutesOnce`](../taskflow-peer/src/test/java/peer/WorkerAssignmentDeduplicationIntegrationTest.java), [`WorkerAssignmentDeduplicationIntegrationTest#duplicateCompletedAssignmentRepublishesSameResult`](../taskflow-peer/src/test/java/peer/WorkerAssignmentDeduplicationIntegrationTest.java), and [`PeerExecutionEngineTest#cacheBoundsAndCapacityEvictionPermitReexecution`](../taskflow-core/src/test/java/peer/engine/PeerExecutionEngineTest.java). |
| 6. Worker finishes; task-result publish fails. | SQLite still shows the task's current `ASSIGNED` identity and lease. The executor has not acknowledged the assignment because it defers acknowledgement until `TASK_RESULT` publish confirmation; the computed result may exist only in the bounded executor cache or staged attempt object. | The executor gives the assignment `RETRY_TRANSIENT`. The adapter publishes a copy to the bounded TTL retry topology with original-route/reason/attempt metadata and acknowledges the source only after confirmation. A live cache republishes the same result after delayed redelivery, while cache loss permits re-execution. Repeated failure ends in operator-visible quarantine rather than an immediate-redelivery loop. Task retry/lease state remains persisted by the coordinator. | Assignment delivery and execution: **yes**. Result publication: **yes**. Authoritative result commitment: **no more than once**. | **Existing split-boundary evidence:** [`RabbitMqCoordinatorConnectionTest#taskResultPublishFailureRequeuesAssignment`](../taskflow-gui/src/test/java/gui/RabbitMqCoordinatorConnectionTest.java) proves the typed participant decision, while [`RabbitMqTransportLiveTest#delaysTransientHandlerRetryWithoutImmediateRedeliverySpinAgainstLiveBroker`](../taskflow-transport-rabbitmq/src/test/java/transport/rabbitmq/RabbitMqTransportLiveTest.java) proves its broker mapping. The earlier combined-test name is [explicitly redirected](FAILURE_MODEL.md#tf-0305--prove-consumer-acknowledgement-semantics); row 7 separately proves the confirmed-but-unobserved result-publication process window. |
| 7. Task result published; broker acknowledgement is lost. | RabbitMQ may already contain the `TASK_RESULT`; the executor did not observe its publish confirmation and may still have the original assignment unacknowledged. SQLite may still be `ASSIGNED` or may already contain the one committed result, depending on delivery timing. | The executor treats the publish outcome as unknown and may republish or re-execute through assignment redelivery. RabbitMQ may redeliver the result if the coordinator's consumer acknowledgement was also interrupted. The SQLite conditional result transition commits a matching assignment once; later matching results are duplicates and obsolete identities are stale. Broker redelivery stops after acknowledgement; task retries stop at the configured task retry limit. | Result delivery, result publication, and execution: **yes**. A second authoritative commit: **no**. | **Existing OS-process and live acknowledgement-window evidence:** [`CrashWindowMatrixTest#lostResultPublishConfirmCannotDoubleCommit`](../taskflow-coordinator/src/test/java/server/CrashWindowMatrixTest.java), [`RabbitMqCoordinatorLiveIntegrationTest#deliveryBeforeAcknowledgementIsRedeliveredAfterCoordinatorConnectionCloses`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqCoordinatorLiveIntegrationTest.java), and [`RabbitMqCoordinatorLiveIntegrationTest#durableCommitBeforeLostAcknowledgementRedeliversAsHarmlessDuplicate`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqCoordinatorLiveIntegrationTest.java). Store/scheduler evidence remains [`DatabaseManagerTest#matchingAssignmentCommitsExactlyOnceAndDuplicateIsTyped`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java) and [`TaskSchedulerPersistenceTest#duplicateResultIsAcknowledgedWithoutRequeueOrSecondSuccess`](../taskflow-core/src/test/java/server/scheduler/TaskSchedulerPersistenceTest.java). |
| 8. Coordinator receives obsolete result after reassignment to a different worker. | SQLite stores the newer current assignment generation and worker B; the delivered result names the older generation and worker A. | The database conditional commit updates zero rows and classifies the delivery as `STALE_ASSIGNMENT`. The coordinator acknowledges it and does not alter result payload, lease, job completion, capacity, or success metrics. It increments `taskflow_task_results_stale_total`, emits `task_result_stale_rejected` with the complete assignment correlation tuple, and schedules no retry for the stale result. | Obsolete execution/result delivery: **yes**. Authoritative commit or current-state mutation: **no**. | **Existing mechanism:** [`DatabaseManagerTest#conditionalResultCommitRejectsOldAttemptWrongAssignmentAndWrongWorker`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), [`TaskSchedulerPersistenceTest#staleResultIsAcknowledgedWithoutRequeueOrSuccessAccounting`](../taskflow-core/src/test/java/server/scheduler/TaskSchedulerPersistenceTest.java), and [`TaskSchedulerFailureTest#expiredLeaseReassignsTaskAndRejectsLateResultFromOldPeer`](../taskflow-core/src/test/java/server/scheduler/TaskSchedulerFailureTest.java). |
| 9. Coordinator receives obsolete result after reassignment to the same worker. | SQLite stores attempt N+1 and assignment ID Y for worker A; the delivered result carries attempt N and assignment ID X for the same worker A. | The database predicate rejects successful N/X as `STALE_ASSIGNMENT`; the pure runtime decision guard rejects unsuccessful N/X before it can close Y. The coordinator acknowledges either form without changing authoritative task, job, lease, capacity, completed-result, or success/failure metrics. It increments only the typed stale-result counter, emits the stale-rejected event rather than the duplicate event, and schedules no retry. Worker identity alone is never sufficient. | Obsolete execution/result delivery: **yes**. Authoritative commit or current-state mutation: **no**. | **Existing deterministic and live evidence:** [`StaleResultTraceDemoTest#printsAndAssertsLeaseExpiryStaleFenceAndCurrentCommitTrace`](../taskflow-coordinator/src/test/java/server/demo/StaleResultTraceDemoTest.java) and its [one-command output contract](STALE_RESULT_DEMO.md), [`AssignmentFencingIntegrationTest#sameWorkerAbaResultCannotCommit`](../taskflow-coordinator/src/test/java/server/rabbitmq/AssignmentFencingIntegrationTest.java), [`RabbitMqCoordinatorLiveIntegrationTest#sameWorkerAbaResultCannotCommitThroughLiveBroker`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqCoordinatorLiveIntegrationTest.java), and [`TaskSchedulerFailureTest#samePeerStaleFailureCannotCloseNewerAssignmentGeneration`](../taskflow-core/src/test/java/server/scheduler/TaskSchedulerFailureTest.java), backed by [`DatabaseManagerTest#sameWorkerAbaResultIsStaleAtStoreBoundary`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java). |
| 10. Task completion committed; coordinator crashes before job completion evaluation. | The last authoritative task result, exact `SUCCEEDED` attempt close, and parent `FINALIZING` status commit in one SQLite transaction after exact task cardinality and result-snapshot presence checks. No final-result outbox row exists yet because plugin aggregation runs outside SQLite. | Startup loads `FINALIZING`, reconstructs the plugin job from ordered committed task snapshots, and repeats deterministic aggregation. It then atomically commits terminal job state, semantic payload, and one logical final-result outbox record. It never reopens a terminal task or trusts a pre-crash in-memory aggregate. Finalization replay stops once the terminal state and corresponding outbox intent commit. | Completion evaluation/finalization invocation: **yes**. Task-result commit, terminal transition, and logical final-result intent: **no more than once**. | **Existing process-kill and deterministic evidence:** [`CrashWindowMatrixTest#resultCommitBeforeFinalizationRecoversTerminalResult`](../taskflow-coordinator/src/test/java/server/CrashWindowMatrixTest.java), [`DatabaseManagerTest#lastResultAndFinalizingIntentRollbackTogetherOnIntentFault`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), [`DatabaseManagerTest#jsonNullTaskResultRemainsPresentForFinalizationRecovery`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), [`DatabaseManagerTest#concurrentFinalizationCreatesOneTerminalStateAndOneOutbox`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), and [`JobFinalizationCrashTest#lastTaskCommitCannotStrandJob`](../taskflow-coordinator/src/test/java/server/JobFinalizationCrashTest.java). |
| 11. Terminal job and final-result outbox row committed; publish not attempted. | One SQLite transaction contains terminal job status, final aggregate payload, and a `PENDING` exact `JOB_RESULT` outbox envelope. | Startup or periodic outbox replay publishes the stored final result. SQLite owns replay state, failed-attempt metadata, and bounded batch selection; retry for this row ends after confirmed, routable publication is marked sent, or pauses on coordinator shutdown. | Final-result delivery: **yes** if publication outcome later becomes uncertain. A second terminal transition or logical final result: **no**. | **Existing process-kill and mechanism evidence:** [`CrashWindowMatrixTest#terminalResultCommitBeforePublishReplays`](../taskflow-coordinator/src/test/java/server/CrashWindowMatrixTest.java), [`DatabaseManagerTest#completedJobOutboxCommitsTerminalStateAndResultMessage`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), [`DatabaseManagerTest#repeatedTypedFinalOutboxCommitsReturnExactDurableRecord`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), [`JobFinalizationCrashTest#lastTaskCommitCannotStrandJob`](../taskflow-coordinator/src/test/java/server/JobFinalizationCrashTest.java), and [`RabbitMqCoordinatorLiveIntegrationTest#replaysSeededPendingOutboxRowsThroughLiveBroker`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqCoordinatorLiveIntegrationTest.java). |
| 12. Final result published; outbox row not marked published. | RabbitMQ has accepted `JOB_RESULT`, the job is terminal in SQLite, and the exact final-result outbox row remains `PENDING`. | The coordinator replays the same stored envelope and eventually marks it sent after a confirmed, routable publish. The requester must tolerate duplicate final-result delivery by job identity. SQLite's terminal state is monotonic and aggregation is not recomputed from mutable memory. Outbox replay for the row stops after sent marking succeeds or pauses at shutdown. | Final-result delivery: **yes**. A second job terminal transition or different authoritative final payload: **no**. | **Existing process-kill and generic outbox evidence:** [`CrashWindowMatrixTest#publishedFinalResultRemainsReplayableUntilMarked`](../taskflow-coordinator/src/test/java/server/CrashWindowMatrixTest.java), [`RabbitMqOutboxReplayerTest#failedSentMarkLeavesConfirmedMessagePendingForIdenticalReplay`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqOutboxReplayerTest.java), and [`RabbitMqCoordinatorLiveIntegrationTest#replaysSeededPendingOutboxRowsThroughLiveBroker`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqCoordinatorLiveIntegrationTest.java). |
| 13. Worker uploads staged output; crashes before result publication. | The object store contains immutable output under the attempt-specific job/task/attempt/assignment key. SQLite still has no authoritative output reference for that object. | Lease expiry or worker-loss handling closes/releases the attempt and may assign a newer generation. Each attempt may conditionally create its own key; only a matching assignment can commit that exact reference to `tasks.result_payload_json`. A late or mis-keyed result cannot replace it. The coordinator collector uses the object's real creation time, waits through the safety window, asks synchronized SQLite to preserve authoritative/current-active keys, and deletes only the remaining exact attempt key. A failed delete is persisted in schema v13 and reclassified before bounded retry. | Staged objects from multiple attempts and re-execution: **yes**. Idempotent delete after the safety window: **yes**. More than one authoritative output reference or deletion of the active/authoritative output: **no**. | **Existing process-kill, staging, fencing, and cleanup evidence:** [`CrashWindowMatrixTest#uploadedOutputBeforeResultIsEventuallyCollected`](../taskflow-coordinator/src/test/java/server/CrashWindowMatrixTest.java), [`ImageConversionProcessorTest#reusesIdenticalAssignmentOutputAndKeepsAttemptsIndependent`](../plugins/conversion/peer/src/test/java/peer/processors/ImageConversionProcessorTest.java), [`ObjectStoreContractTest#putIfAbsentNeverReplacesAnExistingObject`](../taskflow-objectstore-minio/src/test/java/objectstore/minio/ObjectStoreContractTest.java), [`DatabaseManagerTest#classifiesExactAttemptOutputAgainstActiveAndAuthoritativeState`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), [`DatabaseManagerTest#deletionFailureRetryStateSurvivesRestartAndClearsIdempotently`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), and [`OrphanOutputGcTest#uploadedOutputWithoutResultBecomesCollectable`](../taskflow-coordinator/src/test/java/server/objectstore/OrphanOutputGcTest.java). |
| 14. Coordinator restarts with unexpired leases. | SQLite stores `ASSIGNED` tasks with current assignment identity, owner, and lease deadline later than the injected clock; an assignment outbox row may be sent or pending. | Recovery preserves the assignment and schedules its deadline without creating a generation. Any pending outbox row replays the exact identity. A result may still commit while the lease is current; otherwise the lease service handles it when the injected clock reaches expiry. Deadline discovery is priority-indexed, each cycle pops at most `schedulerDeadlineBatchSize` entries, and the entry stops being active after result commitment, release, or expiry. | Exact assignment redelivery and execution: **yes**. A replacement generation before expiry: **no**. A second authoritative result: **no**. | **Existing behavior:** [`CoordinatorStartupRecoveryTest#preservesAssignedTasksWithUnexpiredLeasesOnResume`](../taskflow-coordinator/src/test/java/server/CoordinatorStartupRecoveryTest.java), reusable [`PersistenceContractTest#restartPreservesUnexpiredLease`](../taskflow-core/src/test/java/server/db/PersistenceContractTest.java), and deadline-bound [`SchedulerLoopTest#oneCycleAppliesExactStageLimitsInRequiredOrder`](../taskflow-core/src/test/java/server/scheduler/SchedulerLoopTest.java). |
| 15. Coordinator restarts with expired leases. | SQLite stores an `ASSIGNED` task whose persisted lease deadline is at or before the injected recovery time, plus its attempt audit and assignment identity. | Startup reconciliation conditionally closes the expired attempt, releases the task to `PENDING` without treating restart recovery as a processor retry, and later creates generation N+1 in the atomic assignment transaction. Any N result is stale, including reassignment to the same worker. Reconciliation is batch-bounded and each row stops qualifying after its conditional release or a concurrent terminal transition. | Old and new execution may overlap: **yes**. Old-result commitment or two authoritative results: **no**. | **Existing:** [`CoordinatorStartupRecoveryTest#releasesExpiredAssignedLeasesOnResume`](../taskflow-coordinator/src/test/java/server/CoordinatorStartupRecoveryTest.java) and reusable [`PersistenceContractTest#restartReleasesExpiredLeaseAndFencesOldResult`](../taskflow-core/src/test/java/server/db/PersistenceContractTest.java). |
| 16. RabbitMQ is unavailable during coordinator startup. | SQLite remains authoritative for accepted jobs, assignments, leases, terminal jobs, and pending outbox rows. RabbitMQ has no usable connection; no process-local publisher/consumer state is durable. | The process-owned connection loop keeps retrying, while liveness and readiness report `503/STARTING` because the scheduler loop does not yet exist. One connection owner makes one timeout-bounded attempt at a time with capped configured delay/backoff; it stops on successful connection, coordinator shutdown, or a permanent configuration failure, which ends the process. Once RabbitMQ returns, topology/consumers are restored and the SQLite outbox replayer publishes pending rows in bounded batches. Accepted state is not discarded because the broker is down. | Publication/delivery after recovery: **yes**. Duplicate authoritative transitions: **no**. | **Existing managed proof:** [`RabbitMqBrokerRecoveryIntegrationTest#unavailableStartupAndActiveBrokerRestartRecoverOutboxConsumersAndFencing`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqBrokerRecoveryIntegrationTest.java) starts with RabbitMQ unavailable, observes repeated bounded attempts without process exit/readiness, then restores the broker and connects through the same owner. The same scenario later proves pending outbox replay after another outage. |
| 17. RabbitMQ disconnects while work is active. | SQLite contains authoritative accepted work, current assignments/leases, and coordinator outbox rows. RabbitMQ retains durable queued messages and requeues unacknowledged deliveries after connection loss; an in-flight publish may have an unknown outcome. | Consumers and publishers reconnect with one client recovery loop and configured timeout/capped delay. Broker-held deliveries are redelivered, and pending SQLite outbox rows replay in bounded batches. Lease expiry may create a newer assignment, so old results are fenced. Recovery attempts stop on reconnection or shutdown; message redelivery stops on acknowledgement, permanent rejection, or bounded poison quarantine. | Assignment, result, and final-result delivery and task execution: **yes**. Duplicate authoritative state: **no**. | **Existing managed proof:** [`RabbitMqBrokerRecoveryIntegrationTest#unavailableStartupAndActiveBrokerRestartRecoverOutboxConsumersAndFencing`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqBrokerRecoveryIntegrationTest.java) stops the broker during an active assignment, persists a replacement assignment/outbox row while offline, restores coordinator and participant consumers, replays the exact assignment, fences the stale result, and completes with the current result. Earlier focused evidence remains [`RabbitMqTransportLiveTest#recoversConsumerAndPublisherAfterBrokerSideConnectionDropAgainstLiveBroker`](../taskflow-transport-rabbitmq/src/test/java/transport/rabbitmq/RabbitMqTransportLiveTest.java) and [`RabbitMqCoordinatorLiveIntegrationTest#connectionLossDuringWorkerAssignmentPublishLeavesOutboxReplayable`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqCoordinatorLiveIntegrationTest.java). |
| 18. Scheduler submission lane remains full. | Accepted jobs/tasks stay in SQLite. The ordinary lane is at its configured bound; one fixed task-result reserve remains outside that bound. A not-yet-accepted submission has no accepted SQLite state. | Coordinator `JOB_SUBMIT` and `TASK_RESULT` intake are each independently limited to prefetch `1`. A result may enter the fixed reserve and is dequeued before ordinary FIFO work while still consuming one bounded message unit. Further results wait in RabbitMQ; one that still finds the reserve occupied receives the existing confirmed finite retry handoff. Deadlines run after every message batch. Active/outbox cleanup updates the immutable overload projection, and continuously live submission intake permits eligible new work without restart. | Broker redelivery: **yes**. Silent replacement of an accepted mailbox item: **no**. Manual redrive after retry exhaustion: **possible**. A second authoritative result: **no**. | **Existing:** [`SchedulerMailboxTest#fullSubmissionLaneRetainsOneTaskResultReserveAndDequeuesResultFirst`](../taskflow-core/src/test/java/server/scheduler/SchedulerMailboxTest.java), [`SchedulerOverloadTest#persistentMailboxSaturationPreservesAcceptedWorkAndProgress`](../taskflow-core/src/test/java/server/scheduler/SchedulerOverloadTest.java), [`SchedulerOverloadTest#activeLimitClearsAndAllowsFreshAdmissionWithoutSchedulerRestart`](../taskflow-core/src/test/java/server/scheduler/SchedulerOverloadTest.java), [`RabbitMqTransportLiveTest#routeLocalJobPrefetchDoesNotBlockTaskResultIntakeAgainstLiveBroker`](../taskflow-transport-rabbitmq/src/test/java/transport/rabbitmq/RabbitMqTransportLiveTest.java), [`RabbitMqCoordinatorLiveIntegrationTest#submissionFloodPreservesAcceptedResultsAndRecoversAdmissionAgainstLiveBroker`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqCoordinatorLiveIntegrationTest.java), and the opt-in [`OverloadExperiment`](../taskflow-coordinator/src/test/java/server/OverloadExperiment.java). Reproducible evidence: [`reports/persistent-overload.md`](reports/persistent-overload.md) and [`reports/overload.md`](reports/overload.md). |
| 19. A deterministic poison message repeatedly reaches the coordinator. | Authoritative SQLite domain state is unchanged unless valid work committed before the failure. The typed contract and broker headers record deterministic poison, first/current failure reason, original route, and current delivery attempt. | Deterministic processing failure uses `QUARANTINE_POISON`. After each failure, the adapter publishes to the next explicit TTL retry queue and acknowledges the source only after confirmation. Failure on the configured final processing attempt publishes exactly one terminal quarantine entry. No immediate negative-acknowledge/requeue loop remains. Operators can inspect and manually redrive the quarantine entry with a fresh bounded budget. | Delivery before the configured bound: **yes**. Domain transition from an invalid message: **no**. Automatic delivery after quarantine: **no**. Delivery after explicit redrive: **yes**. | **Existing bounded topology:** [`RabbitMqTransportLiveTest#poisonMessageQuarantinesAfterBoundedAttempts`](../taskflow-transport-rabbitmq/src/test/java/transport/rabbitmq/RabbitMqTransportLiveTest.java), [`RabbitMqTransportDeliveryDispositionTest#deterministicHandlerFailureUsesTheSameBoundedDelayBeforeQuarantine`](../taskflow-transport-rabbitmq/src/test/java/transport/rabbitmq/RabbitMqTransportDeliveryDispositionTest.java), and [`RabbitMqDlqClientTest#quarantinedMessageCanBeInspectedAndManuallyRedrivenWithFreshAttemptBudget`](../taskflow-transport-rabbitmq/src/test/java/transport/rabbitmq/RabbitMqDlqClientTest.java). |
| 20. A valid new submission reaches an admission bound or the pending-outbox count cannot be read. | No J0/T0 job, task, attempt, lease, or outbox row for the candidate has committed. Existing accepted work and pending outbox rows remain authoritative. | Exact owner/hash replay is classified first and returns the existing status or terminal result even while full. A new request that would exceed active jobs, active tasks, submitted-task count, exact inline JSON bytes, or any referenced-payload declaration, or that arrives while the current pending-outbox count is at its threshold, receives a failed protocol-v2 `JOB_RESULT` with typed `admissionRejection`. A count read failure is a storage failure, never an assumed zero. Recovery retains previously accepted work above a newly lowered bound; only new acceptance waits for cleanup. | Submission delivery/retry: **yes**. A durable candidate job/task mutation: **no**. Eviction of accepted work: **no**. | **Existing:** [`SchedulerAdmissionTest`](../taskflow-core/src/test/java/server/scheduler/SchedulerAdmissionTest.java), [`TaskSchedulerPersistenceTest#activeJobAdmissionRejectionPerformsNoSecondDurableCommit`](../taskflow-core/src/test/java/server/scheduler/TaskSchedulerPersistenceTest.java), [`TaskSchedulerPersistenceTest#pendingOutboxCountFailureRejectsWithoutPretendingCountIsZero`](../taskflow-core/src/test/java/server/scheduler/TaskSchedulerPersistenceTest.java), [`DatabaseManagerTest#assignmentCommitBeforePublishLeavesOneDurableIdentityAndPendingOutbox`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), [`DatabaseManagerTest#pendingOutboxAggregateDistinguishesStorageFailure`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), [`AdmissionOverloadExperiment#coordinatorHeapPlateausAtConfiguredBounds`](../taskflow-core/src/test/java/server/scheduler/AdmissionOverloadExperiment.java), and the real-broker/schema-v14 [`OverloadExperiment`](../taskflow-coordinator/src/test/java/server/OverloadExperiment.java), documented in [`reports/overload.md`](reports/overload.md). |
| 21. Object storage is unavailable during conversion input upload or executor download. | Before submission publication, any successfully uploaded inputs are immutable non-authoritative staging objects and no J0/T0 state exists. After assignment, SQLite retains the current assignment/lease while the message carries only a portable object key and metadata. | Payload construction fails before publication when a required upload cannot complete and deletes objects from that failed build best-effort. A download outage/missing object fails processor execution through the existing bounded assignment failure/retry path; no local path fallback occurs. Service recovery allows a later explicit submission or permitted assignment retry to open a new client. Referenced-input retention/deletion is not inferred from coordinator task state and remains an explicit non-goal of the output collector. | Upload attempt or task execution after retry: **yes**. A local-filesystem fallback or authoritative object result: **no**. | **Existing process-kill and storage-failure evidence:** [`CrashWindowMatrixTest#partialObjectUploadCannotBecomeAuthoritative`](../taskflow-coordinator/src/test/java/server/CrashWindowMatrixTest.java), [`ConversionClientPluginTest#deletesUploadedInputsWhenBuildFailsAfterStorage`](../plugins/conversion/client/src/test/java/client/plugins/conversion/ConversionClientPluginTest.java), [`ImageConversionProcessorTest#downloadsReferencedInputByObjectKey`](../plugins/conversion/peer/src/test/java/peer/processors/ImageConversionProcessorTest.java), [`MinioObjectStoreContractTest#separateConversionParticipantsExchangeInputOnlyByPortableObjectKey`](../taskflow-objectstore-minio/src/test/java/objectstore/minio/MinioObjectStoreContractTest.java), and [`ObjectStoreContractTest#unavailableStoreIsClassifiedAsStorageFailure`](../taskflow-objectstore-minio/src/test/java/objectstore/minio/ObjectStoreContractTest.java). |
| 22. Immutable object bytes differ from the declared length or SHA-256. | The portable object reference still identifies the expected key, length, digest, and content type. Before publication, an upload has no J0/T0 authority. After assignment, SQLite retains the exact current assignment and its running attempt; corrupt bytes are never a valid task result. | Upload verification rejects and best-effort deletes a just-written mismatched object. Download verification consumes at most the configured bound and rejects truncated, extended, or same-length corrupt bytes before processor/output acceptance. The executor emits `PERMANENT_PAYLOAD_INTEGRITY`; a current coordinator conditionally closes the exact running attempt as terminal, atomically fails the job, emits `payload_integrity_failure_committed`, increments `taskflow_payload_integrity_failures_total`, and creates no replacement assignment. A persistence failure leaves the assignment authoritative for broker redelivery of the same failure result. | Broker/result delivery may repeat until the terminal write commits: **yes**. Processor invocation after failed verification, logical task retry, or corrupt authoritative output: **no**. | **Existing:** [`ObjectStoreIntegrityContractTest#corruptPayloadIsRejectedBeforeProcessorInvocation`](../taskflow-spi/src/test/java/objectstore/ObjectStoreIntegrityContractTest.java), [`ObjectStoreContractTest#putRejectsBytesThatDoNotMatchTheReference`](../taskflow-objectstore-minio/src/test/java/objectstore/minio/ObjectStoreContractTest.java), [`MinioObjectStoreContractTest#corruptObjectBytesAreRejectedBeforeImageProcessing`](../taskflow-objectstore-minio/src/test/java/objectstore/minio/MinioObjectStoreContractTest.java), [`ConversionClientPluginTest#rejectsCorruptObjectResultBeforeWritingOutput`](../plugins/conversion/client/src/test/java/client/plugins/conversion/ConversionClientPluginTest.java), [`PeerExecutionEngineTest#payloadIntegrityFailureIsPermanentAndEmitsStructuredEvent`](../taskflow-core/src/test/java/peer/engine/PeerExecutionEngineTest.java), [`TaskSchedulerFailureTest#permanentPayloadIntegrityFailureTerminatesWithoutReplacementAssignment`](../taskflow-core/src/test/java/server/scheduler/TaskSchedulerFailureTest.java), and [`TaskSchedulerPersistenceTest#payloadIntegrityFailurePersistsTerminalAttemptWithoutRetry`](../taskflow-core/src/test/java/server/scheduler/TaskSchedulerPersistenceTest.java). |
| 23. SQLite loses write capability while the coordinator process remains alive. | Previously accepted jobs, tasks, attempts, leases, terminal results, and pending outbox rows remain in SQLite; no health probe commits a state change. A candidate new job has no J0/T0 authority. | Liveness remains `UP`, while readiness becomes `DEGRADED` with `SQLITE_NOT_WRITABLE`. The rollback-only write probe exercises the real writer path without committing its no-op update. Exact accepted submission replay is classified before the new-job gate when durable inspection is available; genuinely new work is rejected before in-memory acceptance. Restoring SQLite write capability makes the next probe ready automatically. | Health probes and rejected submission delivery: **yes**. A durable probe mutation or degraded new-job acceptance: **no**. | **Existing:** [`DatabaseManagerTest#writabilityProbeRollsBackAndRecoversAfterInjectedWriteFailure`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java), [`CoordinatorReadinessProbeTest#actualSqliteOutboxAndSchedulerSignalsRecoverWithoutRestart`](../taskflow-coordinator/src/test/java/server/health/CoordinatorReadinessProbeTest.java), [`CoordinatorHealthTest#dependencyLossDegradesAndRecoveryRestoresReadinessWithoutRestart`](../taskflow-coordinator/src/test/java/server/health/CoordinatorHealthTest.java), and [`SchedulerAdmissionTest#degradedCoordinatorRejectsNewJobBeforeInMemoryAcceptance`](../taskflow-core/src/test/java/server/scheduler/SchedulerAdmissionTest.java). |
| 24. The coordinator stops while it deletes old history. | Each batch is one SQLite statement for one finished job with its tasks and attempts, and one for at most 100 old messages. A statement is either complete or has changed nothing. Unfinished jobs are never selected. | The next start continues with the oldest rows that are left. A failed statement is logged and tried again at the next five-minute check. | Submission of a deleted job ID as a new job: **yes**, after the retention time. Loss of a message that could not be sent: **yes**, after the retention time. Loss of an unfinished job: **no**. | **Existing:** [`HistoryRetentionTest#aFailedDeletionChangesNothingAndIsReported`](../taskflow-persistence-sqlite/src/test/java/server/db/HistoryRetentionTest.java), [`HistoryRetentionTest#keepsUnfinishedJobsOfAnyAgeAndRecentlyFinishedJobs`](../taskflow-persistence-sqlite/src/test/java/server/db/HistoryRetentionTest.java), [`HistoryRetentionTest#deletesOldMessagesInBoundedBatchesWhetherOrNotTheyWereSent`](../taskflow-persistence-sqlite/src/test/java/server/db/HistoryRetentionTest.java), and [`HistoryCleanerTest#aStorageFailureWaitsForTheNextCheckInsteadOfRetryingAtOnce`](../taskflow-coordinator/src/test/java/server/retention/HistoryCleanerTest.java). |
| 25. A task needs longer than its time limit, or its executor stops in the meantime. | SQLite stores the `ASSIGNED` task with its exact identity and the lease of the last extension. The time of the last report is only in the coordinator's memory. | While the executor reports the exact assignment, a due limit extends the stored lease in one conditional transaction and then moves the deadlines, at most to the longest run time. A failed write is tried again after 500 ms and does not end the task. Without a report, the task times out 60 seconds after the last one and uses the normal retry limit. After a coordinator restart, the stored lease keeps the assignment until the next report. | A second execution while the first is still reported: **no**, up to the longest run time. After that, or after the reports stop: **yes**. A second authoritative result: **no**. | **Existing:** [`LongTaskIntegrationTest#longTaskFinishesInItsFirstAttemptAcrossACoordinatorRestart`](../taskflow-coordinator/src/test/java/server/LongTaskIntegrationTest.java), [`LeaseServiceExtensionTest#silentExecutorLosesItsTaskOneTimeLimitAfterItsLastReport`](../taskflow-core/src/test/java/server/scheduler/LeaseServiceExtensionTest.java), and [`LeaseServiceExtensionTest#failedLeaseWriteIsRepeatedAndDoesNotEndTheTask`](../taskflow-core/src/test/java/server/scheduler/LeaseServiceExtensionTest.java). |
| 26. All tasks finish, but their results are together too large for one message. | SQLite stores every task as `COMPLETED` with its result, and the job as `FINALIZING`. | The coordinator checks the size before it saves the final message. It commits the job as `COMPLETED` together with a small unsuccessful `JOB_RESULT` that names the limit and the size, so the requester is told at once. The task rows keep the results. The same check answers a repeated submission or a `JOB_RESULT_REQUEST`. A limit above the broker's own is not noticed: the broker then refuses the message each time, until the retention time ends. | Delivery of the reason: **yes**. A second terminal transition: **no**. | **Existing:** [`JobFinalizationCrashTest#recoveredResultTooLargeForOneMessageIsStoredAndReported`](../taskflow-coordinator/src/test/java/server/JobFinalizationCrashTest.java), [`TaskSchedulerPersistenceTest#resultTooLargeForOneMessageCompletesTheJobAndTheRequesterGetsTheReason`](../taskflow-core/src/test/java/server/scheduler/TaskSchedulerPersistenceTest.java), [`TaskSchedulerPersistenceTest#storedResultTooLargeForOneMessageIsAnsweredWithTheReason`](../taskflow-core/src/test/java/server/scheduler/TaskSchedulerPersistenceTest.java), and [`RabbitMqTransportLiveTest#receivesTheLargestAllowedJobResultAgainstLiveBroker`](../taskflow-transport-rabbitmq/src/test/java/transport/rabbitmq/RabbitMqTransportLiveTest.java). |
| 27. A task's last attempt fails; the coordinator crashes before it fails the job. | The attempt is closed as `TERMINAL_FAILURE` with the executor's error, and the task is `FAILED`. The job is still `RUNNING`. | Startup loads the job and finds the failed task. It commits the job as `FAILED` together with one unsuccessful `JOB_RESULT`, which includes the stored error, so the requester still learns the reason. | Delivery of the reason: **yes**. A second terminal transition: **no**. | **Existing:** [`JobFinalizationCrashTest#recoveredJobWithAFailedTaskReportsItsLastError`](../taskflow-coordinator/src/test/java/server/JobFinalizationCrashTest.java). |

## Durable write-fault boundary

Every correctness-relevant live write follows the same failure rule: a
conditional transaction that returns `STORAGE_FAILURE` changes no task/job or
attempt row and grants no permission to mutate the scheduler projection, update
participant capacity/transition metrics, or emit the requested outbound
message. Exact `ALREADY_APPLIED` replay may install the matching projection;
`STALE_STATE` preserves it and is classified.

One-shot scheduler fault tests cover direct and broker assignment, dispatch
release, retry release, terminal task failure, successful result commitment,
direct job completion/failure, and final-result outbox creation in
[`TaskSchedulerPersistenceTest`](../taskflow-core/src/test/java/server/scheduler/TaskSchedulerPersistenceTest.java).
SQLite trigger faults prove transaction rollback for the corresponding task,
attempt, job, and outbox writes in
[`DatabaseManagerTest`](../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java).
[`CoordinatorStartupRecoveryTest#sqliteRestartRecoveryReconstructsCommittedRetryProjectionAndGeneration`](../taskflow-coordinator/src/test/java/server/CoordinatorStartupRecoveryTest.java)
then proves that restart reconstructs the committed pending/retry/generation
projection. Window 10 now uses schema-v11 `FINALIZING`: the last-task T2
transaction durably records that aggregation/J1 remains, and restart completes
it from ordered task snapshots.

## Required test catalog

The linked IDs below are stable acceptance-test contracts. They name the
mechanism-owning task and the minimum deterministic assertion; they do not
claim that a planned class already exists.

<a id="tf-0105--add-database-enforced-conditional-result-commitment"></a>
### TF-0105 — Database-enforced result commitment

- The originally planned `ResultCommitServiceTest#differentWorkerObsoleteResultIsStale`
  is implemented at the owning adapter boundary as
  `DatabaseManagerTest#conditionalResultCommitRejectsOldAttemptWrongAssignmentAndWrongWorker`;
  it returns the typed stale outcome and proves authoritative assignment/lease
  fields and the running attempt do not change. Scheduler acknowledgement is
  covered by `TaskSchedulerPersistenceTest#staleResultIsAcknowledgedWithoutRequeueOrSuccessAccounting`.

<a id="tf-0106--implement-same-worker-aba-protection-end-to-end"></a>
### TF-0106 — Same-worker ABA protection

- `AssignmentFencingIntegrationTest#sameWorkerAbaResultCannotCommit` now drives
  the complete deterministic scheduler/SQLite scenario, and
  `RabbitMqCoordinatorLiveIntegrationTest#sameWorkerAbaResultCannotCommitThroughLiveBroker`
  repeats it through RabbitMQ. Both reassign to the same participant under a
  new attempt/assignment ID, acknowledge the old result as stale without
  payload/job/lease/capacity/success mutation, and commit only the new result.
  The deterministic scenario also asserts the complete five-field correlation
  tuple on assignment-created, stale-rejected, and committed events, plus the
  typed fencing counters and absence of a duplicate-result event for the stale
  delivery.

<a id="tf-0107--define-worker-side-duplicate-assignment-behavior"></a>
### TF-0107 — Executor assignment deduplication

- `WorkerAssignmentDeduplicationIntegrationTest#duplicateRunningAssignmentExecutesOnce`
  holds the first execution under controlled synchronization, acknowledges the
  duplicate delivery, and observes one processor invocation and one result.
- `WorkerAssignmentDeduplicationIntegrationTest#duplicateCompletedAssignmentRepublishesSameResult`
  replays the same cached result object and serialized identity without a
  second processor invocation. `PeerExecutionEngineTest` separately proves
  capacity/TTL bounds and safe re-execution after eviction or restart.

<a id="tf-0206--make-job-completion-and-final-result-publication-transactional"></a>
### TF-0206 — Transactional job finalization

- `JobFinalizationCrashTest#lastTaskCommitCannotStrandJob` fails at the
  last-task/`FINALIZING` boundary, restarts, and observes one terminal job plus
  one logical final-result outbox intent. Store-level fault and concurrent
  finalizer tests cover rollback and duplicate invocation at the same boundary.

<a id="tf-0207--formalize-duplicate-job-submission-semantics"></a>
### TF-0207 — Duplicate submission semantics

- `DuplicateSubmissionIntegrationTest#lostAcceptanceResponseReplaysAcceptedJob`
  repeats the same owner/job/request hash after a lost response and observes
  the original job and task identities without new rows. This deterministic
  restart test now exists, alongside terminal-result replay, typed hash/owner
  conflicts, concurrent store convergence, and hash/job/task rollback tests;
  `CrashWindowMatrixTest#acceptedJobSurvivesLostAcceptanceResponse` supplies
  the corresponding OS-process-kill boundary.

<a id="tf-0303--implement-bounded-delayed-broker-retry"></a>
### TF-0303 — Bounded delayed broker retry

- `RabbitMqTransportLiveTest#poisonMessageQuarantinesAfterBoundedAttempts`
  asserts the configured delays/count, preserved reason/original route, one
  terminal quarantine delivery, and confirmed manual redrive.

<a id="tf-0305--prove-consumer-acknowledgement-semantics"></a>
### TF-0305 — Consumer acknowledgement semantics

- `RabbitMqCoordinatorLiveIntegrationTest#deliveryBeforeAcknowledgementIsRedeliveredAfterCoordinatorConnectionCloses`
  defers a live broker delivery, closes the coordinator connection without
  settlement, and observes the same message with RabbitMQ's redelivery flag.
- `RabbitMqCoordinatorLiveIntegrationTest#durableCommitBeforeLostAcknowledgementRedeliversAsHarmlessDuplicate`
  closes the connection after the exact SQLite result commit but before the
  acknowledgement frame. A replacement consumer receives the same result,
  SQLite returns `DUPLICATE_ALREADY_COMPLETED`, the delivery is acknowledged,
  and the attempt/success counts remain one.
- `RabbitMqCoordinatorShutdownLiveIntegrationTest#shutdownDrainsAcceptedDeliveryAndReturnsPostStopDeliveryToRabbitMq`
  proves the synchronized shutdown boundary: an admitted delivery drains and
  acknowledges, while a delivery racing after intake closure stays unsettled
  and returns to RabbitMQ on channel close.
- The earlier combined name
  `BrokerAcknowledgementIntegrationTest#resultPublishFailureRequeuesOriginalAssignment`
  is redirected to the existing
  [`RabbitMqCoordinatorConnectionTest#taskResultPublishFailureRequeuesAssignment`](../taskflow-gui/src/test/java/gui/RabbitMqCoordinatorConnectionTest.java)
  participant decision plus
  [`RabbitMqTransportLiveTest#delaysTransientHandlerRetryWithoutImmediateRedeliverySpinAgainstLiveBroker`](../taskflow-transport-rabbitmq/src/test/java/transport/rabbitmq/RabbitMqTransportLiveTest.java)
  live retry mapping. The OS-process matrix separately covers the
  confirmed-but-unobserved result-publication window in row 7.

<a id="tf-0306--add-broker-outage-and-restart-recovery"></a>
### TF-0306 — Broker outage and restart recovery

- The two planned scenario IDs are implemented together by
  [`RabbitMqBrokerRecoveryIntegrationTest#unavailableStartupAndActiveBrokerRestartRecoverOutboxConsumersAndFencing`](../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqBrokerRecoveryIntegrationTest.java).
  The managed Testcontainers/Toxiproxy scenario starts with RabbitMQ
  unavailable, observes bounded startup retries, restores it, starts active
  work, stops the broker again, commits a replacement assignment and pending
  outbox row while offline, then restarts RabbitMQ. Recovered shared/peer
  consumers receive exact replay; the old result is fenced; and the current
  result makes the job terminal.

<a id="tf-0405--add-explicit-admission-control"></a>
### TF-0405 — Explicit admission control

- `AdmissionPolicyTest` fixes the exact active-job, active-task, and
  pending-outbox boundaries without infrastructure.
- `SchedulerAdmissionTest` proves typed static and dynamic rejection, plugin
  task-expansion recount, exact replay while full, and recovery above a lowered
  bound without evicting accepted work.
- `TaskSchedulerPersistenceTest` proves that active-work and outbox rejection,
  plus typed outbox-count storage failure, perform no candidate J0/T0 write.
- `AdmissionOverloadExperiment#coordinatorHeapPlateausAtConfiguredBounds` is
  the opt-in bounded-heap acceptance experiment documented in the
  [TF-0405 report](reports/admission-overload.md).

<a id="tf-0406--define-persistent-overload-behavior"></a>
### TF-0406 — Persistent overload behavior

- `SchedulerOverloadTest#persistentMailboxSaturationPreservesAcceptedWorkAndProgress`
  holds the capacity-`1` submission lane at its bound, proves one task result
  enters and completes in one scheduler cycle while deadline work continues,
  and records stable fixed-heap baseline/changed evidence.
- `SchedulerOverloadTest#activeLimitClearsAndAllowsFreshAdmissionWithoutSchedulerRestart`
  proves typed rejection performs no candidate commit and cleanup permits a
  fresh durable admission on the same scheduler thread.
- The RabbitMQ transport and coordinator live tests prove route-local
  submission credit, persistent flood rejection, accepted-result progress, and
  automatic admission recovery.

<a id="tf-0506--add-orphan-output-garbage-collection"></a>
### TF-0506 — Orphan-output collection

- `OrphanOutputGcTest#uploadedOutputWithoutResultBecomesCollectable` uploads
  under an attempt key, omits result publication, advances an injected clock
  beyond the safety window, and deletes only the non-authoritative object.
- `OrphanOutputGcTest#staleAttemptIsDeletedWhileActiveAndAuthoritativeOutputsArePreserved`
  proves the three SQLite classifications in one bounded pass.
- `OrphanOutputGcTest#objectStoreOutageRecordsFailureAndLaterBoundedBatchRetriesIt`
  plus
  `DatabaseManagerTest#deletionFailureRetryStateSurvivesRestartAndClearsIdempotently`
  prove outage deferral and durable idempotent retry.

<a id="tf-0701--add-reusable-persistence-contract-tests"></a>
### TF-0701 — Persistence contract proof

The reusable
[`PersistenceContractTest`](../taskflow-core/src/test/java/server/db/PersistenceContractTest.java)
runs all behavioral methods unchanged through
[`SqlitePersistenceContractTest`](../taskflow-persistence-sqlite/src/test/java/server/db/SqlitePersistenceContractTest.java):

- [`PersistenceContractTest#acceptedJobSurvivesCoordinatorRestart`](../taskflow-core/src/test/java/server/db/PersistenceContractTest.java)
  reopens the store after committed acceptance and reconstructs the same
  job/tasks.
- [`PersistenceContractTest#matchingAssignmentCommitsExactlyOnce`](../taskflow-core/src/test/java/server/db/PersistenceContractTest.java)
  submits a matching result twice and observes one commit plus one typed
  duplicate.
- [`PersistenceContractTest#restartPreservesUnexpiredLease`](../taskflow-core/src/test/java/server/db/PersistenceContractTest.java)
  attempts release with injected time before expiry and retains the exact
  assignment identity and running attempt.
- [`PersistenceContractTest#restartReleasesExpiredLeaseAndFencesOldResult`](../taskflow-core/src/test/java/server/db/PersistenceContractTest.java)
  recovers at exact expiry, creates the next generation, rejects the old
  result, and commits the current result.

Ten additional inherited methods cover atomic job/task and assignment/outbox
creation, idempotent submission conflicts, generation advancement, persisted
retry, stale classification, terminal monotonicity, final-result outbox
commit, previous-schema migration, and durable outbox failure/publish/reopen
state. SQLite-specific trigger-fault and concurrency tests remain linked in
the matrix above; the separate process crash-window suite exercises the
cross-component kill seams.

<a id="tf-0702--add-reusable-broker-contract-tests"></a>
### TF-0702 — Broker contract proof

The reusable
[`BrokerTransportContractTest`](../taskflow-spi/src/test/java/transport/BrokerTransportContractTest.java)
runs all nine behavioral methods unchanged through
[`RabbitMqBrokerContractTest`](../taskflow-transport-rabbitmq/src/test/java/transport/rabbitmq/RabbitMqBrokerContractTest.java)
under managed RabbitMQ and Toxiproxy:

- [`#publisherConfirmsAcceptedPublication`](../taskflow-spi/src/test/java/transport/BrokerTransportContractTest.java)
  binds successful return to broker-confirmed delivery.
- [`#unroutablePeerPublicationIsDetected`](../taskflow-spi/src/test/java/transport/BrokerTransportContractTest.java)
  observes failure from a mandatory peer publish without a binding.
- [`#manualAcknowledgementOwnsDeliverySettlement`](../taskflow-spi/src/test/java/transport/BrokerTransportContractTest.java)
  observes one unacknowledged delivery until the test explicitly settles it.
- [`#consumerDeathRedeliversUnacknowledgedMessage`](../taskflow-spi/src/test/java/transport/BrokerTransportContractTest.java)
  closes the first consumer connection and requires the replacement consumer
  to observe RabbitMQ's redelivery classification.
- [`#delayedRetryUsesBoundedConfiguredStages`](../taskflow-spi/src/test/java/transport/BrokerTransportContractTest.java)
  uses the configured TTL delay and stops after the second handler accepts.
- [`#retryExhaustionQuarantinesExactlyOnce`](../taskflow-spi/src/test/java/transport/BrokerTransportContractTest.java)
  exhausts the exact configured processing-attempt count and inspects one
  terminal quarantine entry with route/reason/disposition metadata.
- [`#duplicateDeliveriesAcceptDuplicateClassification`](../taskflow-spi/src/test/java/transport/BrokerTransportContractTest.java)
  settles two copies of one logical event through the duplicate disposition
  without quarantine.
- [`#establishedTransportReconnectsAfterBrokerRestart`](../taskflow-spi/src/test/java/transport/BrokerTransportContractTest.java)
  stops/restarts the broker behind a stable endpoint and requires the original
  transport and consumer to recover.
- [`#durableTopologyAndPersistentMessageSurviveBrokerRestart`](../taskflow-spi/src/test/java/transport/BrokerTransportContractTest.java)
  inspects durable shared resources, ephemeral peer resources, and one queued
  persistent message after a second real broker restart.

The binding owns infrastructure lifecycle and bounded broker inspection only.
It does not replace coordinator/SQLite crash-window tests, prove clustered
failover, or make ephemeral offline-peer routes durable.

<a id="tf-0704--add-model-based-property-tests"></a>
### TF-0704 — Bounded model-based scheduler proof

- [`TaskFlowModelPropertyTest#generatedSequencesPreserveDurableSchedulerProperties`](../taskflow-coordinator/src/test/java/server/TaskFlowModelPropertyTest.java)
  applies assignment, duplicate assignment, success, duplicate result, stale
  result, retryable failure, lease expiry, executor disconnect, restart, and
  outbox replay events to an independent reference model and the real
  scheduler/SQLite runtime.
- After every event it compares durable job, task, attempt, assignment, retry,
  terminal, capacity, and outbox state; restart hydration must equal the same
  durable model.
- [`TaskFlowModelPropertyTest#duplicateEventsDoNotDuplicateAuthoritativeTransitions`](../taskflow-coordinator/src/test/java/server/TaskFlowModelPropertyTest.java)
  gives the duplicate/stale families a stable focused test ID.
- Push-fast CI runs the exact bounded seed set. Failures include the decimal
  and hexadecimal seed plus the full event trace. See
  [`MODEL_BASED_TESTING.md`](MODEL_BASED_TESTING.md) for seeds, bounds, the
  reproduction command, and non-goals.
- Scheduled chaos runs the same model with an explicit larger bounded
  seed/step range, records the exact seed before execution, and retains
  Surefire traces even on failure. See
  [`CI_EVIDENCE_TIERS.md`](CI_EVIDENCE_TIERS.md).

<a id="tf-0705--automate-the-crash-window-matrix"></a>
### TF-0705 — Process/failpoint crash-window proof

[`CrashWindowMatrixTest`](../taskflow-coordinator/src/test/java/server/CrashWindowMatrixTest.java)
now starts a separate child JVM for every named failpoint, waits for the
boundary signal, kills that operating-system process forcibly, and verifies
recovery from the surviving SQLite/RabbitMQ/MinIO state in the parent.

The nine stable methods cover job commit/lost response, assignment/outbox
commit, assignment confirm before sent marking, uncertain task-result
publication, authoritative result commit before finalization, terminal
job/final-outbox commit, final-result confirm before sent marking, interrupted
object streaming, and completed attempt-output upload before result
publication. The managed suite uses RabbitMQ and MinIO Testcontainers plus a
stable Toxiproxy AMQP endpoint. See the
[process crash-window report](CRASH_WINDOW_MATRIX.md) for the exact mapping,
command, bounds, and limitations.

## Retry ownership and termination rules

The matrix deliberately names the component that owns every retry. The compact
rules below apply wherever that component appears:

| Retry owner | Durable retry state | Bound and stop condition |
|---|---|---|
| Requester submission replay | SQLite `jobId`, requester identity, and canonical request hash | TaskFlow performs no hidden automatic submission loop. Each explicit call ends with a response or transport failure; a permanent idempotency conflict forbids replay as the same request. |
| Coordinator outbox replayer | SQLite outbox row, exact envelope, publication-attempt metadata, and next eligible time | Each pass and retry rate are bounded. A transient-outage row is retained rather than discarded; work for that row stops after confirmed/routable publication is marked sent, or when the row is deleted after the retention time in [ADR 0016](adr/0016-delete-old-history.md), and pauses while the coordinator is stopped. |
| RabbitMQ consumer delivery | Broker queue/unacknowledged delivery plus typed disposition, TTL retry queues, final quarantine, and explicit route/reason/attempt headers | Prefetch bounds concurrent deliveries. Invalid deliveries terminate through reject-without-requeue. Transient and deterministic-poison failures use a finite schedule; the source is acknowledged after confirmed handoff, and exhausted delivery stops in quarantine until an operator explicitly redrives it. Coordinator shutdown first closes intake and drains admitted work; unsettled work returns to RabbitMQ when the channel closes. |
| Task lease/retry service | SQLite task assignment, lease deadline, attempt audit, and distinct task `retry_count` | Deadline and dispatch discovery is index-driven and each cycle has configured finite deadline/dispatch budgets. A task stops retrying on success, permanent failure, or configured task retry exhaustion. Assignment generation never substitutes for retry count. |
| Executor duplicate/result handling | RabbitMQ assignment delivery plus bounded assignment-ID cache; staged output when applicable | Cache size and TTL are bounded. Broker handling stops on acknowledged confirmed result, permanent rejection, terminal retry outcome, or executor shutdown; cache loss may permit re-execution. |
| Broker connection recovery | Client recovery state plus SQLite outbox and RabbitMQ durable queues | One initial owner or one client recovery loop performs timeout-bounded attempts with capped configured delay/backoff. Initial work stops on connection, permanent configuration failure, or shutdown interrupt; established recovery stops on reconnection or transport shutdown. I10 makes no progress claim while RabbitMQ remains unavailable. |
| Orphan-output collector | Attempt-specific object key plus SQLite assignment/output-reference state and recorded deletion failure | Selection is safety-window and batch bounded. Processing stops when deletion succeeds or the object is authoritative; a store outage defers the next bounded-rate batch. |

## Current proof boundary

This matrix exposes target behavior before implementation so later mechanisms
can be judged against a stable failure contract. On the current baseline:

- the scheduler obtains an assignment UUID candidate from the injected
  generator, while SQLite conditionally owns the next attempt number and
  atomically commits that UUID, task/audit state, and exact `TASK_ASSIGN`
  outbox serialization;
- lifecycle/recovery time and assignment UUID candidates are injectable; exact
  clock and ID tests cover task transitions, timeout/lease expiry, recovery,
  and the broker-outbox assignment boundary without sleeping for expiry;
- successful-result commitment is database-conditional on the full assignment
  tuple, and the complete same-participant ABA sequence is proved at the
  store boundary, through deterministic scheduler/SQLite integration, and
  through live RabbitMQ delivery;
- bounded generated sequences now compare an independent reference model with
  the real scheduler, SQLite, capacity ledger, recovery path, and outbox
  replayer after every event. The fixed CI seeds cover duplicates, stale
  results, retryable failures, lease expiry, executor disconnect, restart, and
  replay without wall-clock sleeps;
- coordinator delivery ownership is proved across healthy connection-close
  failpoints before acknowledgement and after durable result commitment.
  Graceful shutdown closes intake before draining admitted envelopes and
  returns post-stop unsettled work to RabbitMQ. The managed broker test now
  proves unavailable startup and broker-process restart during active work;
- lost-response submission replay now uses the schema-v12 canonical request
  hash and requester-owner tuple, including an OS-process kill immediately
  after the job transaction commits;
- executor assignment deduplication uses the bounded, configurable in-memory
  assignment-ID cache proved above; cache loss still permits re-execution and
  therefore does not replace coordinator fencing;
- paired server/executor plugins declare retry safety; unsafe work is rejected
  before acceptance under the current positive retry configuration, while a
  keyed plugin remains responsible for using its documented external key;
- typed broker delivery classification, bounded delayed retry, automatic final
  quarantine, failure metadata, and manual quarantine redrive are implemented
  for routes that remain bound while a delayed message returns. Automatic
  topology recovery restores a continuously connected participant route after
  broker restart, but cannot recreate a route while that participant is
  offline;
- broker publication remains at least once; the process crash harness proves
  the named publication/mark windows while retaining exact durable identities;
- the MinIO/S3 streaming port, adapter contract, local Compose environment,
  runtime references, integrity checks, immutable attempt output staging,
  authoritative pointer commitment, and bounded orphan-output collection are
  implemented. Interrupted upload and upload-before-result process windows are
  proved; automatic input-object retention/deletion remains separate scope;
- single-broker stop/restart recovery is proved; clustered/zero-downtime
  failover and participant-side durable result replay are not; and
- weighted capacity, explicit configured admission bounds, persistent-overload
  result/deadline progress, and automatic admission recovery are implemented.
  Deterministic round-robin fairness and capacity-wait reactivation are also
  implemented.

Accordingly, a linked current unit or live test marked **Partial** must not be
used to claim the corresponding row is closed. Phase 7 completes the matrix
only when every row links to an automated failpoint test or reproducible
experiment and all earlier mechanism-owning tasks have passed their gates.
