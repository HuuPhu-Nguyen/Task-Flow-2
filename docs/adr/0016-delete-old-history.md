# 0016: Delete Finished Jobs After A Retention Time

Status: Accepted

Date: 2026-12-22

Scope: finished jobs, their tasks and attempts, and outgoing messages in the
coordinator's SQLite database.

## Context

The coordinator never deleted anything. Completed jobs, their results, and
messages that RabbitMQ had already confirmed stayed in `taskflow.db` forever. A
run with 100,000 tasks left a file of 109 MB, so a coordinator that keeps
running would fill its disk. A message that can never be delivered, such as the
result for a requester that has left, also stayed and was sent again about once
per second.

A finished job is still useful for a while. A requester can fetch its result
again, and [ADR 0013](0013-requester-scoped-job-submission-idempotency.md) uses
the stored job to recognize a repeated submission.

## Decision

The coordinator deletes a completed or failed job, with its tasks and attempts,
when it finished longer ago than the retention time. It deletes a message when it
was sent, or was created and never sent, longer ago than that. The default is 30
days. `TASKFLOW_HISTORY_RETENTION_MS` changes it, and `0` keeps everything.

Unfinished jobs are never deleted, no matter how old they are.

`HistoryCleaner` checks every five minutes and at startup. One batch deletes one
job and at most 100 messages. When there is more to delete, the next batch
follows after 10 ms. Schema version 15 adds two indexes that find the oldest
rows directly.

The shortest retention time is one hour. A repeated delivery of a submission
must still find the stored job, or the job would run again.

## Alternatives Considered

- **Delete a message as soon as it is sent:** rejected because a transition that
  is repeated after an unclear failure looks for its stored message.
- **Keep unsent messages forever:** rejected because the file would keep growing
  with messages that can never be delivered. When such a message is deleted, its
  job is deleted by the same rule, or its task has long been assigned again.
- **Delete many jobs in one transaction:** rejected because the scheduler waits
  for the same database connection. On a copy of the 100,000-task database, one
  job with 250 tasks took about 6 ms and ten such jobs about 100 ms.
- **Limit the size instead of the age:** rejected because a burst of work could
  then delete a job minutes after it finished.
- **Leave it to the operator:** rejected as the default because the file would
  keep growing until somebody noticed.

## Consequences

- After a job is deleted, its result cannot be requested again. The same job ID
  then counts as a new submission and runs again. The retention time must
  therefore be longer than any broker outage and any requester's retry period.
- The result files of a deleted job in object storage no longer belong to a
  stored task. The existing orphan-output collector deletes them.
- The first start with this version deletes history that is already older than
  30 days.
- The file does not become smaller, because SQLite reuses the free pages. It
  stops growing once old rows leave as fast as new ones arrive.
- An older coordinator refuses to open a version 15 database.
- Deletion uses the coordinator's clock. A clock that is set too far ahead
  deletes history too early.
- One small row for each participant ID stays in `peer_registry`.

## Conditions That Would Invalidate This Decision

A replacement ADR is required if finished jobs must be kept for legal or audit
reasons, if results need a different retention time than their jobs, or if
several coordinators share one state store.

## Evidence

- [`HistoryRetentionTest`](../../taskflow-persistence-sqlite/src/test/java/server/db/HistoryRetentionTest.java)
  covers which jobs and messages are deleted and which are kept, repeated
  submissions, late results, result files, a failed deletion, and the change from
  schema version 14.
- [`HistoryCleanerTest`](../../taskflow-coordinator/src/test/java/server/retention/HistoryCleanerTest.java)
  covers the time limit, batch pauses, storage failures, settings, and shutdown.
- [`RabbitMqCoordinatorShutdownTest#everyDatabaseUserStopsBeforeSharedDatabaseCloses`](../../taskflow-coordinator/src/test/java/server/RabbitMqCoordinatorShutdownTest.java)
  covers the shutdown order.

## Related Documents

- [ADR 0008: SQLite single-writer state store](0008-sqlite-single-writer-state-store.md)
- [ADR 0011: Object storage for large payloads](0011-object-storage-large-payloads.md)
- [ADR 0013: Requester-scoped job-submission idempotency](0013-requester-scoped-job-submission-idempotency.md)
- [Guarantees and non-goals](../GUARANTEES.md)
- [Running and operating TaskFlow](../OPERATIONS.md#change-the-settings)
