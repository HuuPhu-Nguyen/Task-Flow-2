# 0017: Extend A Task's Limits While Its Executor Reports It

Status: Accepted

Date: 2026-12-22

Scope: the time limit and lease of an assigned task, the content of executor
heartbeats, and the RabbitMQ prefetch of participants.

## Context

Every assignment had a fixed time limit of 60 seconds and a fixed lease of 120
seconds. The coordinator could not tell a slow task from a dead executor. A task
that needed 90 seconds was therefore assigned 20 times. Every attempt finished
its work, every result came too late, and the job failed.

A longer fixed limit alone would hide other failures. A participant's own queue
is temporary, so a broker restart can lose an assignment that is still waiting in
it. The executor is alive in that case, and only the time limit starts the task
again.

## Decision

The heartbeat of an executor lists the assignments that it has accepted and not
finished. The coordinator remembers in memory when each of them was last
reported. When the time limit or the lease of a task is due, `LeaseService`
looks for a report of that exact assignment. If there is one, both limits count
from the last report instead of the start:

| Limit | New end | Default |
|---|---|---|
| Time limit | last report plus `taskTimeoutMs` | 60 seconds |
| Lease | last report plus `taskLeaseMs` | 120 seconds |
| Longest run time | start plus `taskMaxRuntimeMs`; neither limit goes beyond it | 15 minutes |

The later lease is stored before the deadlines move, and only for the exact
current assignment. If this write fails, the task keeps running, and the
coordinator tries again after 500 ms. The reports in a heartbeat cause no
scheduler work and no additional database write, so a long task costs one small
transaction about once a minute.

Executors send a heartbeat every 20 seconds instead of 30. One lost heartbeat
then does not end a task.

A participant asks RabbitMQ for at least as many unconfirmed messages as its
executor has capacity units. With the previous default of `3`, further tasks
waited in the queue, where the executor did not know them and could not report
them.

## Alternatives Considered

- **Raise the fixed limit:** rejected because a lost assignment would then wait
  just as long before the next attempt.
- **Count any heartbeat of the participant:** rejected because an executor can be
  alive without having the task.
- **Store every report in SQLite:** rejected because each heartbeat would then
  write a row for every running task. A restarted coordinator learns the same from
  the next heartbeat.
- **Let plugins report progress:** rejected because every plugin would have to do
  it. The longest run time ends a plugin that hangs.
- **Give assignments their own channel and prefetch:** rejected because an
  executor whose assignment channel closed would still send heartbeats, but get
  no work.

## Consequences

- An executor that stops, and an assignment that never arrived, are still noticed
  60 seconds after the last sign of life.
- A plugin that hangs is now ended after 15 minutes instead of 60 seconds,
  because its executor still reports the task.
- A task that needs longer than the longest run time fails only after all its
  attempts. The setting must be raised first. Above 30 minutes, RabbitMQ's
  [acknowledgement timeout](https://www.rabbitmq.com/docs/3.13/consumers#acknowledgement-timeout)
  must be raised as well.
- `taskTimeoutMs` should stay at 60 seconds or more. A value below the heartbeat
  interval can end a task between two reports.
- An older executor sends no list, so its tasks keep the fixed limits. An older
  coordinator ignores the list. No protocol or schema version changes.
- An executor now runs as many tasks at once as its capacity allows. With the
  default prefetch it was three at most.
- A restarted coordinator gives a recovered task a new time limit but keeps the
  stored lease. An outage longer than the rest of the lease, which is at least 60
  seconds with the default settings, starts the task again.
- A heartbeat counts from the moment the coordinator receives it. After a
  coordinator outage, a waiting heartbeat of a dead executor can delay the next
  attempt by up to 60 seconds.
- A heartbeat lists at most 1,000 assignments, the oldest first. Further ones
  keep the fixed limits until they move up.

## Conditions That Would Invalidate This Decision

A replacement ADR is required if tasks must run for hours, if a hanging plugin
must be noticed before the longest run time, or if one executor regularly holds
more than 1,000 assignments.

## Evidence

- [`LongTaskIntegrationTest`](../../taskflow-coordinator/src/test/java/server/LongTaskIntegrationTest.java)
  runs a five-minute task on a simulated clock with a real SQLite file and a
  coordinator restart. It finishes in its first attempt.
- [`LeaseServiceExtensionTest`](../../taskflow-core/src/test/java/server/scheduler/LeaseServiceExtensionTest.java)
  covers an executor that stops reporting, a report of another assignment, the
  longest run time, a failed write, a stale assignment, and an arriving result.
- [`PersistenceContractTest#leaseExtensionNeedsTheExactRunningAssignmentAndSurvivesRestart`](../../taskflow-core/src/test/java/server/db/PersistenceContractTest.java)
  and [`DatabaseManagerTest#leaseExtensionChangesTaskAndAttemptTogetherOrNotAtAll`](../../taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java)
  cover the stored lease.
- [`PeerInfoAssignmentReportTest`](../../taskflow-core/src/test/java/server/registry/PeerInfoAssignmentReportTest.java)
  covers which heartbeats count and how many reports stay in memory.
- [`MessageValidatorTest`](../../taskflow-spi/src/test/java/protocol/MessageValidatorTest.java)
  and [`RabbitMqMessageCodecTest`](../../taskflow-transport-rabbitmq/src/test/java/transport/rabbitmq/RabbitMqMessageCodecTest.java)
  cover the list in the heartbeat and heartbeats without it.
- [`RabbitMqTransportConfigTest`](../../taskflow-transport-rabbitmq/src/test/java/transport/rabbitmq/RabbitMqTransportConfigTest.java)
  covers the participant prefetch.

## Related Documents

- [ADR 0010: At-least-once execution with generation-fenced results](0010-at-least-once-generation-fenced-results.md)
- [ADR 0012: Simple weighted-capacity scheduling](0012-simple-weighted-capacity-scheduling.md)
- [ADR 0015: Match result intake to the result reserve](0015-match-result-intake-to-reserve.md)
- [Execution guarantees](../EXECUTION_GUARANTEES.md#retry-and-timeout-policy)
- [Running and operating TaskFlow](../OPERATIONS.md#change-the-settings)
