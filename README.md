# TaskFlow

[![CI](https://github.com/HuuPhu-Nguyen/Task-Flow-2/actions/workflows/ci.yml/badge.svg)](https://github.com/HuuPhu-Nguyen/Task-Flow-2/actions/workflows/ci.yml)

TaskFlow splits a large job, such as converting a few hundred pictures, into
small tasks, runs the tasks on several worker processes, and combines the
results. Its focus is what happens when something fails: a worker stops in the
middle of a task, a message arrives twice, or the central coordinator restarts.
Accepted work must survive, and no task may ever get two accepted results.

In technical terms, it is a coordinator-mediated distributed task-execution
framework with dual-role participant nodes. A participant can submit jobs as a
requester, execute coordinator-assigned tasks as an executor (the worker role), or
perform both roles. One coordinator is the sole authority for scheduling, leases,
retries, durable state, accepted results, and job completion.

**Built with** Java 21, RabbitMQ, SQLite, Docker, MinIO/S3 storage, JavaFX,
Maven, JUnit 5, and Testcontainers.

**How it was tested**

- A [100,000-task run](docs/reports/correctness-chaos.md) with duplicate
  messages, late results, and dropped connections. RabbitMQ restarted after one
  third of the tasks and the coordinator after two thirds. Every task completed,
  and no outdated result was accepted. The run took about 12 minutes with four
  executors inside one test program.
- A [speed test](docs/reports/scaling.md) without failures. Four executor
  processes completed about 165 small tasks per second for one minute, and about
  150 per second over an 11-minute run of 100,000 tasks. Both tests used one
  laptop with an Intel i5-13500HX, 64 GB of memory, and Windows 11.
- [Nine crash tests](docs/CRASH_WINDOW_MATRIX.md) that kill a process at a
  critical moment, such as after saving an assignment but before sending it.
- More than 850 automated tests, including
  [tests against real RabbitMQ and object storage](docs/CI_EVIDENCE_TIERS.md).

You can [run it with four commands](#quick-start).

## Why it is technically interesting

Handing out tasks is easy while everything works. These four problems make it
hard.

**A slow executor answers after its task went to someone else.** Every assignment
gets a new ID and attempt number, and a result must match both. The rule is one
conditional update in SQLite, shortened here from
[`TaskResultTransaction`](taskflow-persistence-sqlite/src/main/java/server/db/TaskResultTransaction.java):

```sql
UPDATE tasks SET status = 'COMPLETED', result_payload_json = ?
WHERE task_id = ?
  AND status = 'ASSIGNED'
  AND attempt_number = ?
  AND assignment_id = ?
  AND assigned_peer_id = ?
```

A late result changes no row,
[even when it comes from the same executor](taskflow-coordinator/src/test/java/server/rabbitmq/AssignmentFencingIntegrationTest.java).

**The coordinator crashes between saving and sending.** The outgoing message is
saved in the same transaction as the state change, which is known as a
transactional outbox. After a restart the coordinator
[sends the saved message again](docs/CRASH_WINDOW_MATRIX.md). It keeps its
assignment ID, so sending it twice cannot create a second accepted result.

**A message fails every time.** It gets a
[limited number of retries](taskflow-transport-rabbitmq/src/test/java/transport/rabbitmq/RabbitMqTransportLiveTest.java),
by default after 1, 5, and 30 seconds, and then moves to a quarantine queue. There
an operator can
[inspect it and send it back](docs/OPERATIONS.md#repair-failed-messages).

**More work arrives than the coordinator can hold.** Its queues and batches have
fixed limits. New jobs are rejected with a reason
[while accepted work continues](docs/reports/overload.md).

## Architecture

```mermaid
flowchart LR
    subgraph P["Participants"]
        R["Requester role<br/>submits jobs"]
        E["Executor role<br/>runs tasks"]
    end
    Q[("RabbitMQ<br/>carries<br/>messages")]
    S[("MinIO / S3<br/>large files,<br/>optional")]
    C["Coordinator<br/>assigns tasks,<br/>accepts results"]
    D[("SQLite<br/>authoritative<br/>state, outbox")]

    R <-- "1 job →<br/>← 4 final result" --> Q
    E <-- "← 2 task<br/>3 result →" --> Q
    Q <--> C
    C <--> D
    R <-.-> S
    E <-.-> S
```

1. **Submit.** The requester sends a job. The coordinator checks it and saves the
   job with all its tasks in one transaction.
2. **Assign.** The coordinator picks an executor with free capacity. It saves the
   assignment, its deadline, and the outgoing message together, and then sends
   the message.
3. **Execute.** The executor runs the task and returns the result with its
   assignment ID. SQLite accepts the result only while that assignment is
   current. If the deadline passes first, the task is assigned again.
4. **Finish.** After the last task, the coordinator combines the results, saves
   the final result with its message, and sends it to the requester.

SQLite is the only authority on what has happened. RabbitMQ carries messages, and
object storage holds files that are too large for a message. This diagram is
simplified. The [detailed diagrams](docs/ARCHITECTURE_DIAGRAMS.md) also show the
transactions, restart recovery, and file cleanup.

### Modules

| Module | Contents |
|---|---|
| `taskflow-core` | Scheduler and state rules, without any infrastructure code |
| `taskflow-coordinator` | The coordinator program with its health, metrics, and status commands |
| `taskflow-peer`, `taskflow-gui` | The participant as a command-line program and as a desktop app |
| `taskflow-persistence-sqlite` | Transactions, outbox, and restart recovery |
| `taskflow-transport-rabbitmq` | Messaging with confirms, retries, and quarantine |
| `taskflow-objectstore-minio` | Storage for large files |
| `taskflow-spi` | Message types, plugin interfaces, and reusable contract tests |
| `plugins/conversion`, `plugins/text`, `plugins/example` | Image and video conversion, text analysis, and a template for new workloads |

In the code, participants are often called peers, which is an older name.

### Where to start in the code

- [`AssignmentService`](taskflow-core/src/main/java/server/scheduler/AssignmentService.java)
  hands out tasks,
  [`LeaseService`](taskflow-core/src/main/java/server/scheduler/LeaseService.java)
  takes back late ones, and
  [`ResultCommitService`](taskflow-core/src/main/java/server/scheduler/ResultCommitService.java)
  handles results.
- [`AssignmentFencingIntegrationTest`](taskflow-coordinator/src/test/java/server/rabbitmq/AssignmentFencingIntegrationTest.java)
  shows a late result being rejected.
- [`CrashWindowMatrixTest`](taskflow-coordinator/src/test/java/server/CrashWindowMatrixTest.java)
  kills processes and checks what survived.

## Quick start

You need Git and Docker with Compose. Java is not needed.

```bash
git clone https://github.com/HuuPhu-Nguyen/Task-Flow-2.git
cd Task-Flow-2
docker compose --progress plain build
docker compose up --no-build --abort-on-container-exit --exit-code-from submitter
```

The first build downloads more than 1 GB and can take several minutes. The demo
then starts RabbitMQ, the coordinator, and two participants, and converts 12
small generated pictures. The results are in `target/demo-results`. To clean up:

```bash
docker compose down --remove-orphans
```

### Watch it handle a failure

This demo needs Java 21 or newer and Docker. The first run downloads libraries
and can print nothing for a few minutes. On Windows, run it in PowerShell:

```powershell
.\scripts\demo-reviewer.ps1
```

On Linux and macOS:

```bash
./mvnw -q -pl taskflow-coordinator -am -Dtaskflow.reviewer.demo=true \
  -Dtest=ReviewerDemoTest -Dsurefire.failIfNoSpecifiedTests=false test \
  | grep -E '^(TF0804|\[ERROR\])'
```

It prints the steps of one job whose first executor goes silent. Shortened:

```text
TRACE 3 ASSIGNED worker_id=reviewer-worker-a attempt_number=1
TRACE 4 WORKER_PAUSED worker_id=reviewer-worker-a
TRACE 5 LEASE_EXPIRED attempt_number=1 outcome=RETRY_SCHEDULED
TRACE 6 REASSIGNED worker_id=reviewer-worker-b attempt_number=2
TRACE 7 STALE_REJECTED attempt_number=1
TRACE 8 CURRENT_COMMITTED attempt_number=2 result=current-result
TRACE 9 COMPLETED authoritative_results=1 final_result=current-result
TRACE 10 COORDINATOR_RESTARTED persisted_job_status=COMPLETED
RESULT PASS trace_steps=12
```

The [reviewer demo](docs/REVIEWER_DEMO.md) explains each step. A
[smaller version](docs/STALE_RESULT_DEMO.md) needs no Docker. On Windows:

```powershell
.\scripts\demo-stale-result-fencing.ps1
```

On Linux and macOS:

```bash
./mvnw -q -pl taskflow-coordinator -am -Dtest=StaleResultTraceDemoTest \
  -Dsurefire.failIfNoSpecifiedTests=false test | grep -E '^(TF0604|\[ERROR\])'
```

### Run the programs directly

[Running and operating TaskFlow](docs/OPERATIONS.md) has the commands for the
coordinator, the participants, the desktop app, the status checks, and the tests.

## Verified guarantees

> TaskFlow provides at-least-once task execution with generation-fenced,
> single-authoritative result commitment.

In other words, a task may run more than once, but only one result counts.

1. **Only the current assignment can commit a result.** Duplicate, outdated, and
   unknown results are recognized and change nothing. Evidence:
   [database tests](taskflow-persistence-sqlite/src/test/java/server/db/DatabaseManagerTest.java),
   [message-level test](taskflow-coordinator/src/test/java/server/rabbitmq/RabbitMqCoordinatorLiveIntegrationTest.java),
   and the [100,000-task run](docs/reports/correctness-chaos.md).
2. **Accepted work survives a coordinator restart.** A job is saved with all its
   tasks before it counts as accepted, and every assignment and final result is
   saved together with its outgoing message. At startup the coordinator rebuilds
   unfinished work from SQLite, and it refuses to start if it cannot read all of
   it. Evidence:
   [persistence contract](taskflow-core/src/test/java/server/db/PersistenceContractTest.java),
   [startup tests](taskflow-coordinator/src/test/java/server/RabbitMqTaskCoordinatorServerStartupTest.java),
   [crash tests](docs/CRASH_WINDOW_MATRIX.md), and
   [recovery times](docs/reports/recovery.md).
3. **Normal operation has fixed limits.** Admission, the coordinator's mailbox,
   and the work of each scheduler cycle are bounded. Startup is the exception: it
   loads all unfinished jobs at once. Evidence:
   [admission tests](taskflow-core/src/test/java/server/scheduler/AdmissionPolicyTest.java),
   [mailbox tests](taskflow-core/src/test/java/server/scheduler/SchedulerMailboxTest.java),
   and the [overload run](docs/reports/overload.md).

[Guarantees and non-goals](docs/GUARANTEES.md) is the full contract, with ten
invariants and their tests.

## Explicit limitations

- **One coordinator, no failover.** Work pauses while it is down and continues
  after a restart. There is no consensus, high availability, or multi-region
  operation. See [ADR 0007](docs/adr/0007-single-authoritative-coordinator.md).
- **At least once, not exactly once.** A plugin that changes something outside
  TaskFlow must
  [tolerate being run again](docs/PLUGIN_AUTHORING.md).
- **Not production-ready.** RabbitMQ support has no built-in TLS and no cluster
  failover, and each participant's own queues are temporary. See
  [RabbitMQ scope](docs/RABBITMQ_SCOPE.md).
- **A task may run for 15 minutes.** After that it is assigned again, and a late
  result is not used. See
  [how to change the limit](docs/OPERATIONS.md#change-the-settings).
- **All results of a job must fit into one message.** By default, that is about
  24 MiB of converted files per job. If a job has more, its user gets an error
  instead of the files. See
  [Large job results](docs/PAYLOAD_STORAGE.md#large-job-results).
- **Finished jobs are deleted after 30 days.** After that, a result cannot be
  requested again, and the same job ID starts a new job. See
  [how to change it](docs/OPERATIONS.md#change-the-settings).
- **Tiny tasks reach the coordinator's limit.** In the
  [scaling test](docs/reports/scaling.md), throughput stops rising at about 165
  tasks per second with four executors. The packaged demo converts about 60
  one-pixel pictures per second.
- **Measured on one computer.** The reports use synthetic work. They do not
  predict production capacity or speed across several computers.
- **Independent tasks only.** A task cannot wait for another task in its job.
- **No user accounts.** Job tokens protect results, but there are no logins or
  permissions. See [Participant lifecycle](docs/PEER_LIFECYCLE.md).
- **A basic desktop app.** It has no list of earlier jobs, and after a restart it
  cannot fetch the result of one.

## Evidence and deeper documentation

| Topic | Documents |
|---|---|
| Each main claim with its test and limit | [Claim-to-evidence matrix](docs/CLAIM_EVIDENCE.md) |
| What can fail, and what happens then | [Failure model](docs/FAILURE_MODEL.md), [crash tests](docs/CRASH_WINDOW_MATRIX.md) |
| Measurements, each with its command | [Failure run](docs/reports/correctness-chaos.md), [scaling](docs/reports/scaling.md), [recovery](docs/reports/recovery.md), [overload](docs/reports/overload.md) |
| Design | [Diagrams](docs/ARCHITECTURE_DIAGRAMS.md), [state machine](docs/STATE_MACHINE.md), [scheduler](docs/SCHEDULER.md), [decision records](docs/adr/README.md) |
| Messages and roles | [Protocol](docs/PROTOCOL_COMPATIBILITY.md), [RabbitMQ scope](docs/RABBITMQ_SCOPE.md), [participant identity](docs/PEER_IDENTITY.md) |
| Running it | [Operations](docs/OPERATIONS.md), [health](docs/HEALTH.md), [observability](docs/OBSERVABILITY.md), [large files](docs/PAYLOAD_STORAGE.md), [packaging](docs/RELEASE_PACKAGING.md) |
| Adding a workload | [Plugin authoring](docs/PLUGIN_AUTHORING.md) |
| What GitHub tests on every push | [CI evidence tiers](docs/CI_EVIDENCE_TIERS.md) |

Built by Phu Nguyen and Todd Klinger. Released under the [MIT License](LICENSE).
