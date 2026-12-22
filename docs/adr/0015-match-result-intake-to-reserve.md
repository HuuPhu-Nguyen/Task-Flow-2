# 0015: Match Result Intake To The Result Reserve

Status: Accepted; the participant prefetch is changed by [ADR 0017](0017-extend-limits-of-reported-tasks.md)

Date: 2026-12-22

Scope: the RabbitMQ prefetch for `TASK_RESULT` on the single authoritative
coordinator. Every other decision in ADR 0014 still applies.

## Context

ADR 0014 reserves one mailbox slot for `TASK_RESULT` but left its consumer at
the configured prefetch, default `3`. RabbitMQ could then hand over three
results while the mailbox had room for one. The others were refused and sent
through the delayed retry queues, which wait 1, 5, and 30 seconds.

This happened in ordinary work, not only under overload. In seven runs of the
Compose demo with 256 one-pixel images, 69 to 84 results were refused each time.
In two of the runs one result was refused three times, so a job that needs about
four seconds took about 40. A fourth refusal would have put a valid result in
quarantine. The scaling, chaos, and recovery harnesses did not show the problem
because they set prefetch `1` on every route.

## Decision

The coordinator consumes `TASK_RESULT` on its own channel, with a prefetch equal
to the capacity of the result reserve. The reserve stays at one slot.

RabbitMQ keeps every further result in its queue, in order, and delivers the
next one when the scheduler settles the current one. The finite retry path stays
for a result that still finds the reserve occupied, such as a redelivery after a
lost connection.

## Alternatives Considered

- **Raise the reserve to the configured prefetch:** rejected because the
  prefetch setting would then also change the memory bound. ADR 0014 rejects
  such a knob, and the measured workload does not need more slots.
- **Block the consumer callback until the slot is free:** rejected because it
  would hold a client thread, and the ingress gate that shutdown needs, for as
  long as a scheduler cycle takes.
- **Shorten the retry delays:** rejected because a normal situation would still
  use up the four delivery attempts that exist for failures.

## Consequences

- Total scheduler-envelope capacity is still the configured capacity plus one.
- At most one task result is unacknowledged at the coordinator.
- Each result costs one more broker round trip before the next one arrives. A
  slow network to the broker therefore lowers the completion rate.
- `TASKFLOW_RABBITMQ_PREFETCH` no longer affects result intake. It still applies
  to heartbeats and participants.
- No protocol field, schema version, retry schedule, or public default changes.

## Conditions That Would Invalidate This Decision

A replacement ADR is required if a measured supported workload is limited by the
broker round trip per result. It may raise the reserve, but it must keep a fixed
finite bound and a prefetch that never exceeds it.

## Evidence And Implementation Status

- `RabbitMqTaskCoordinatorServer#subscribeTaskResults`
- [`RabbitMqCoordinatorResultIntakeLiveIntegrationTest`](../../taskflow-coordinator/src/test/java/server/RabbitMqCoordinatorResultIntakeLiveIntegrationTest.java)
- [`RabbitMqBrokerRecoveryIntegrationTest`](../../taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqBrokerRecoveryIntegrationTest.java)
- [Packaged-program check in the scaling report](../reports/scaling.md#check-with-the-packaged-program)

## Related Documents

- [ADR 0014: Reserve result progress and reduce submission intake](0014-persistent-overload-intake.md)
- [Backpressure scope](../BACKPRESSURE_SCOPE.md)
- [RabbitMQ scope](../RABBITMQ_SCOPE.md)
