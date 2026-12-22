# TF-0707 Scaling Experiment

The report-grade matrix was last measured on 2026-12-21, through the shipped
assignment publisher. On this workload and host, completion throughput rose
from 145.856 tasks/s with one executor worker to 165.269 tasks/s with four,
then stayed level at 165.725 tasks/s with eight. Eight-worker parallel
efficiency was 14.203%, so this result is a measured coordinator-side scaling
plateau, not a linear-scaling or production-capacity claim.

The matrix runs the coordinator inside a test harness. The packaged program,
with heartbeats and default settings, converts about 60 one-pixel images per
second in the Compose demo. See
[Check with the packaged program](#check-with-the-packaged-program).

This version replaces the 2026-07-29 results of 101.603-123.602 tasks/s. Those
used a test-only assignment publisher and did not describe the shipped
coordinator, which then completed about 3.6 tasks/s. See
[before and after the publish-wait fix](#before-and-after-the-publish-wait-fix).

## Reproduce

Prerequisites are Git, Docker Engine, PowerShell 5.1 or newer, and a JDK
version 21 or newer on `PATH`. From a clean checkout of the measured revision:

```powershell
git checkout 21bbf22eb2e6fa71cff43d1b2d9b77ce93dcca21
git status --short
.\scripts\verify-scaling.ps1
```

The [PowerShell verifier](../../scripts/verify-scaling.ps1) fixes the matrix at
1, 2, 4, and 8 workers. It rejects a dirty report-grade checkout, fewer than
10,000 measured tasks, invalid bounded inputs, or an existing output
directory. Each point runs in a fresh Maven/Surefire JVM, starts a fresh
RabbitMQ Testcontainers container, creates a fresh schema-v14 SQLite database,
and starts the requested executor workers as separate child JVMs. The wrapper
then validates configuration, terminal and authority audits, CSV row counts,
worker startup and clean exit evidence, outbox and broker drain, and raw-file
checksums.

`-Calibration` and its optional `-AllowDirty` switch exist only for developing
the harness. Their results are not report-grade evidence.

Generated raw evidence is intentionally ignored under `target/scaling/`;
rerunning the command regenerates these links:

- [matrix and calculated efficiency](../../target/scaling/matrix.csv);
- [generated run summary](../../target/scaling/summary.md);
- [run identity and wrapper inputs](../../target/scaling/run.properties);
- [machine, JVM, Maven, and Docker profile](../../target/scaling/environment.txt);
- [raw-file SHA-256 manifest](../../target/scaling/checksums.sha256);
- one-, two-, four-, and eight-worker
  [point directories](../../target/scaling/), each containing configuration
  and metrics properties, 10,000 task-latency rows, SQLite write samples,
  resource samples, worker metrics and lifecycle evidence, and the audited
  SQLite database;
- Maven output in `target/scaling/workers-N.maven.log`.

The report-grade bundle contained 96 checksummed files. Independent
recalculation matched every entry in `checksums.sha256`; the manifest file
itself had SHA-256
`ea4030d8ccbb31f70a31d1c4f77d6e2aa50888f6b3e66aa0e89b80813ea2fb19`.
The matrix checksum recorded inside the manifest was
`ef198a29f1e02449556b8172e924841abb36520a13f62bf3388e2565d65a019e`.

## Tested revision and environment

| Item | Recorded value |
|---|---|
| Tested commit | `21bbf22eb2e6fa71cff43d1b2d9b77ce93dcca21`, recorded as `7c09028c8b758f56b82a68c7892c2399fc59c143` |
| Worktree / report grade | Clean / `true` |
| Start time | 2026-12-21 22:21:25 UTC-05:00 |
| Time zone | Eastern Standard Time |
| OS | Windows 11, JVM-reported `10.0.26300.0`, X64 |
| CPU | 13th Gen Intel Core i5-13500HX, 20 logical processors |
| Physical memory | 68,425,736,192 bytes (63.73 GiB) |
| Java | Oracle Java `25.0.2` LTS, HotSpot 64-bit Server VM |
| Compiler target | Java release 21 |
| Maven | Wrapper-managed Apache Maven `3.9.9` |
| Docker Engine | `29.8.0` |
| RabbitMQ | `rabbitmq:3.13-management` |
| Coordinator-harness JVM | `-Xms256m -Xmx1g` |
| Each worker JVM | `-Xms32m -Xmx128m` |
| Other host load | Four unrelated Kubernetes node containers on the same Docker Engine; 4.0% average host CPU before the benchmark session |

The commit message was edited after the runs, which changed the commit ID but no
files. Both IDs have the file tree `5f89cc24500e6bddc18a0f9d65dbe28b821d3dd9`.

## Workload and measurement definitions

Every matrix point used the same inputs:

| Input | Value |
|---|---:|
| Warm-up | 1,000 tasks in 4 jobs |
| Measured work | 10,000 tasks in 40 jobs |
| Tasks per job | 250 |
| Executor capacity per worker | 1 |
| Task body | 300,000 deterministic integer-mix iterations |
| Payload | 128 UTF-8-compatible characters, carried in the broker message |
| Resource sample interval | 100 ms |
| Completion timeout | 900 seconds per point |
| Run order | 1, 2, 4, then 8 workers |
| Repetitions | One report-grade run per point |

The harness uses the production `TaskScheduler`, schema-v14
`DatabaseManager`, transactional coordinator outbox, protocol-v2 messages, and
a real RabbitMQ broker. The requester and bounded resource/queue samplers run
in the coordinator harness process; each executor worker runs in a separate
JVM.

The measurements mean:

- Completion duration starts immediately before measured job publication and
  ends after all measured tasks and jobs are durably `COMPLETED`. Throughput is
  10,000 divided by that duration.
- Assignment latency starts at the requester timestamp immediately before its
  confirmed job publication and ends at `task_attempts.started_at` for the
  authoritative successful attempt. End-to-end latency uses the same start and
  the durable `tasks.completed_at` timestamp. These persisted timestamps have
  millisecond resolution. Percentiles use nearest rank across exactly 10,000
  measured tasks.
- Coordinator CPU is the process CPU-time delta divided by measured drain
  duration. Core percent treats one fully busy logical core as 100%; host
  percent divides that value by the 20 logical processors. This is the
  coordinator-requester-sampler JVM, not an isolated scheduler metric.
- Heap is `MemoryMXBean` used heap in that same JVM. No forced garbage
  collection is used.
- Worker utilization is the sum of time spent in the deterministic task body
  divided by measured drain duration and worker count. It excludes broker
  delivery and confirmed result publication, so it is compute utilization,
  not whole-process CPU.
- RabbitMQ depth is the management API `messages` total (ready plus unacked)
  across all queues in the run namespace, sampled approximately every 100 ms.
- SQLite latency times existing top-level mutation calls while the measured
  workload runs. It is not disk-device latency or a single SQL-statement
  profile.
- Parallel efficiency is measured throughput divided by one-worker throughput
  and worker count.

Assignments use the shipped path: `RabbitMqSchedulerOutput` over
`RabbitMqTransport`, wired as in `RabbitMqTaskCoordinatorServer`. Each one is a
persistent, mandatory message. The coordinator publishes them one at a time and
marks the outbox row sent only after a routed publisher confirm. Executor
workers also publish their results through the shipped transport.

## Results

### Completion throughput and scaling

| Workers | Completion duration (s) | Throughput (tasks/s) | Speedup vs. 1 worker | Parallel efficiency |
|---:|---:|---:|---:|---:|
| 1 | 68.561 | 145.856 | 1.000x | 100.000% |
| 2 | 63.388 | 157.758 | 1.082x | 54.080% |
| 4 | 60.507 | 165.269 | 1.133x | 28.327% |
| 8 | 60.341 | 165.725 | 1.136x | 14.203% |

The complete four-point wrapper took 365 seconds, including four Maven
invocations, JVM and container startup, warm-up, validation, shutdown, and
checksum generation. That wrapper time is not used to calculate throughput.

### Sustained throughput

A separate 100,000-task run of the tested commit with four workers checked that
the rate holds for longer than a one-minute point. It is one calibration run
started directly through Maven, not part of the report-grade matrix:

```powershell
$env:TASKFLOW_LOG_LEVEL = "WARN"; $env:TASKFLOW_TEST_LOG_LEVEL = "WARN"
.\mvnw.cmd -pl taskflow-coordinator -am "-Dtest=ScalingExperiment" "-Dsurefire.failIfNoSpecifiedTests=false" "-DargLine=-Xms256m -Xmx1g" "-Dtaskflow.scaling.reportGrade=false" "-Dtaskflow.scaling.workers=4" "-Dtaskflow.scaling.tasks=100000" "-Dtaskflow.scaling.warmupTasks=1000" "-Dtaskflow.scaling.tasksPerJob=250" "-Dtaskflow.scaling.workUnits=300000" "-Dtaskflow.scaling.payloadBytes=128" "-Dtaskflow.scaling.timeoutSeconds=1700" "-Dtaskflow.scaling.sampleIntervalMillis=100" "-Dtaskflow.scaling.output=$PWD\target\scaling-sustained" test
```

All 100,000 tasks and 400 jobs completed. From the second to the tenth minute,
each minute averaged 157.8-161.7 tasks/s. The whole run averaged 149.815 tasks/s
over 667.488 seconds, including job acceptance at the start and the final tail.

### Task latency

All values are milliseconds.

| Workers | Assignment p50 | Assignment p95 | Assignment p99 | Assignment max | End-to-end p50 | End-to-end p95 | End-to-end p99 | End-to-end max |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 34,496 | 64,471 | 67,154 | 67,815 | 34,499 | 64,474 | 67,157 | 67,818 |
| 2 | 31,162 | 59,627 | 62,126 | 62,711 | 31,171 | 59,635 | 62,136 | 62,720 |
| 4 | 30,281 | 56,892 | 59,258 | 59,914 | 30,302 | 56,911 | 59,282 | 59,925 |
| 8 | 29,409 | 57,048 | 59,477 | 60,114 | 29,453 | 57,091 | 59,525 | 60,141 |

### Coordinator and worker observations

| Workers | Coordinator CPU, core % | Coordinator CPU, host % | Heap before (bytes) | Peak heap (bytes) | Worker compute utilization | Worker executions | Extra executions |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 31.563% | 1.578% | 57,289,152 | 174,063,616 | 8.889% | 10,018 | 18 |
| 2 | 33.202% | 1.660% | 56,288,904 | 174,280,952 | 4.845% | 10,023 | 23 |
| 4 | 33.620% | 1.681% | 59,024,592 | 173,891,496 | 2.544% | 10,022 | 22 |
| 8 | 32.754% | 1.638% | 57,405,288 | 174,302,904 | 1.282% | 10,020 | 20 |

Executor assignment was balanced: the two-worker authoritative distribution
was 5,000/5,000; the four-worker range was 2,498-2,502; and the eight-worker
range was 1,249-1,251. The 18-23 extra executions are expected evidence of
at-least-once delivery/publication behavior and are reported separately from
authoritative completion. The durable audit found exactly one matching
successful authoritative attempt per measured task in every point.

### RabbitMQ and SQLite

All SQLite values are milliseconds.

| Workers | RabbitMQ depth p50/p95/p99/max | SQLite writes | SQLite p50 | SQLite p95 | SQLite p99 | SQLite max |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0 / 0 / 0 / 0 | 40,156 | 1.356 | 1.837 | 2.437 | 24.929 |
| 2 | 0 / 0 / 0 / 0 | 40,166 | 1.156 | 1.785 | 2.442 | 30.193 |
| 4 | 0 / 0 / 0 / 0 | 40,164 | 1.177 | 1.789 | 2.295 | 28.455 |
| 8 | 0 / 0 / 0 / 0 | 40,160 | 1.171 | 1.795 | 2.265 | 13.390 |

The write samples cover measured job acceptance, peer-capacity updates, task
assignment plus outbox intent, task-result commits including extra deliveries,
job completion plus final-result outbox intent, and publication marking.
Resource sample counts were 674, 623, 595, and 593 for the 1/2/4/8 points.

Zero sampled broker depth does not mean that no work was waiting. Capacity
gating publishes assignments only when an executor advertises availability,
so most waiting work remains durable coordinator/task state rather than a
RabbitMQ backlog. The 100 ms management sample can also miss shorter queue
occupancy.

## Before and after the publish-wait fix

Until the tested commit, the shipped publisher waited up to 250 ms after every
confirmed mandatory message, in case RabbitMQ returned it as unroutable. A
routable message is never returned, so every assignment paid the full wait, and
the coordinator publishes assignments one at a time. RabbitMQ sends a return
before the confirm, so the outcome is already known when the confirm arrives.
The tested commit reads it then and does not wait.

| Workers | Before (tasks/s) | After (tasks/s) |
|---:|---:|---:|
| 1 | 3.567 | 145.856 |
| 2 | 3.566 | 157.758 |
| 4 | 3.566 | 165.269 |
| 8 | 3.565 | 165.725 |

Both columns use this harness, host, and day. The after column is the
report-grade matrix above. The before column is commit
`59fa2ebed6e949d900dd6099597fb1c8457bf6c4`, which already measures the shipped
publisher but still waits. It is a calibration run with 100 measured tasks per
point, because 10,000 tasks at that rate would take about 47 minutes per point:

```powershell
git checkout 59fa2ebed6e949d900dd6099597fb1c8457bf6c4
.\scripts\verify-scaling.ps1 -Calibration -TaskCount 100 -WarmupTaskCount 10 -TasksPerJob 25 -OutputDirectory target/scaling-before
```

That run recorded the commit under its ID before the same message edit,
`dfc6129fab65480e8ba3ea5fc37656a0cc67a019`. Both IDs have the file tree
`486ae7c02ee729bcc24048dc27abd1aa09ed8a8a`.

As a same-size control, one 100-task run of the tested commit took 1.0 seconds
at two, four, and eight workers, against 28.0 seconds before. The harness polls
for completion once per second, so that size cannot resolve the faster revision.
The one-worker point took 6.0 seconds: each result reached the coordinator about
45 ms later than in the 10,000-task run, and the cause was not investigated.

## Check with the packaged program

The harness registers each worker once, sends no heartbeats afterwards, and uses
RabbitMQ prefetch `1` on every route. In the packaged program an executor sends a
heartbeat whenever its free capacity changes, the coordinator stores each one in
SQLite, and the default prefetch is `3`. Since `080176b`, an executor's prefetch is
at least its capacity. The Compose demo covers that path:

```bash
git checkout d6f04731607c1de18673e5fa964980108b43f0bd
docker compose --progress plain build
TASKFLOW_DEMO_FILE_COUNT=256 docker compose up --no-build --abort-on-container-exit --exit-code-from submitter
docker compose down --remove-orphans
```

The last row of the table uses the same commands with
`080176bd472a583375c3fa1a6227d998d84e860b`.

One job converts 256 one-pixel PNG images, the most that the default limits
accept, on three participants. Job time runs from the coordinator's
`job_started` event to its `job_completed` event. The first three rows have three
runs each and the last row has five, on the host above, on 2026-12-22, in
containers with Java 21 (`eclipse-temurin:21-jre`).

| Coordinator commit | Change | First sends that failed | Results refused | Job times (s) |
|---|---|---:|---:|---:|
| `586fe44` | Runnable jars start again | 229-241 | 276-308 | 9.93, 59.75, 9.92 |
| `1e2b429` | Heartbeats no longer interrupt a send | 0 | 76-81 | 9.82, 9.42, 9.40 |
| `d6f0473` | Results wait in RabbitMQ until there is room | 0 | 0 | 3.95, 4.03, 4.05 |
| `080176b` | Longer tasks, history cleanup, newer libraries | 0 | 0 | 4.22, 4.36, 4.21, 4.11, 4.04 |

The third row is about 64 images/s and the last about 61. Two runs of `905b493`,
the commit before the changes in the last row, took 4.26 and 4.02 s in the same
session, so these runs show no slowdown. Every run returned 256 valid PNG files. A
refused result waits 1, 5, and then 30 seconds, so the first two commits vary
from run to run: four earlier runs of each, timed less exactly, took about 8 to
41 seconds. [ADR 0015](../adr/0015-match-result-intake-to-reserve.md) records the
change.

For the first two rows only the coordinator program was replaced, because the
participants are the same in the first three commits. The image for the last row
was built just before its commit, from the same program files. All times in the
table use the host clock. On this host the clock in Docker's virtual machine ran
at 90% of real time and sometimes jumped, which also made the retry delays about
11% longer.

The result is not comparable with the matrix: the task, the payload, and the
number of participants differ, and the cost of each difference was not measured.

## Integrity audit

The wrapper and an independent read-only SQLite query agreed at every point:

| Audit field | 1 worker | 2 workers | 4 workers | 8 workers |
|---|---:|---:|---:|---:|
| Schema version | 14 | 14 | 14 | 14 |
| Measured jobs / completed | 40 / 40 | 40 / 40 | 40 / 40 | 40 / 40 |
| Measured tasks / completed | 10,000 / 10,000 | 10,000 / 10,000 | 10,000 / 10,000 | 10,000 / 10,000 |
| Successful authoritative attempts | 10,000 | 10,000 | 10,000 | 10,000 |
| Running attempts | 0 | 0 | 0 | 0 |
| Pending measured tasks | 0 | 0 | 0 | 0 |
| Pending outbox rows at completion | 0 | 0 | 0 | 0 |
| Broker messages at completion | 0 | 0 | 0 | 0 |

The raw task-latency CSVs each contained exactly 10,000 rows; SQLite write CSV
counts were 40,156, 40,166, 40,164, and 40,160; resource sample counts matched
their metrics properties; worker-metric row counts matched 1/2/4/8; every
worker produced ready, stop, and metrics evidence, exited cleanly, and
produced no failure signal. `PRAGMA integrity_check` returned `ok` for all four
databases.

## Bottleneck interpretation

Throughput rose 8.2% from one to two workers, 4.8% from two to four, and 0.3%
from four to eight. At the same time, aggregate worker compute utilization fell
from 8.889% to 1.282%, while coordinator-harness CPU stayed around 32-34% of
one logical core and sampled broker queue depth stayed at zero. Adding executor
compute capacity therefore does not address the limiting path for this task
shape.

Assignment and end-to-end percentiles differ by only milliseconds to tens of
milliseconds, while assignment p50 is 29-34 seconds. Because all measured
jobs are submitted near the start, the dominant observed latency is waiting
for the coordinator to durably assign work, not executing the lightweight
task after assignment.

The raw write samples point to SQLite as the largest remaining cost. Every
mutation goes through one synchronized store and one connection, about four
times per task: the assignment with its outbox row, the publication mark, the
result, and the executor capacity update.

| Workers | Drain (s) | Summed SQLite mutation time (s) | Share of drain |
|---:|---:|---:|---:|
| 1 | 68.6 | 54.7 | 79.7% |
| 2 | 63.4 | 49.7 | 78.5% |
| 4 | 60.5 | 50.8 | 83.9% |
| 8 | 60.3 | 51.1 | 84.6% |

Each sample includes any wait for the store's lock, and the experiment did not
profile scheduling or broker confirms separately. The shares therefore narrow
the bottleneck but do not prove a single root cause, and further profiling
would be required before tuning.

## Scope and limitations

- This is one ordered run per point on one host. It has no repetitions,
  randomized order, confidence intervals, controlled thermal state, or
  multi-host network effects.
- The coordinator, requester, and samplers share one JVM. Coordinator CPU and
  heap therefore include requester publication, result collection, the
  RabbitMQ management client, and raw sample retention.
- Executors are separate JVMs but run a synchronous lightweight integer-mix
  fixture at capacity one. The result does not predict native conversion,
  plugin, object-store, disk-streaming, or externally rate-limited workloads.
- The harness sends no capacity heartbeats. The packaged program stores one in
  SQLite for every capacity change, so these rates do not predict its speed.
- Payloads are 128 bytes and remain in broker messages. MinIO transfer and
  object-orphan cleanup are outside this experiment.
- Each point uses one coordinator, one local SQLite database, and one
  single-node RabbitMQ container. Multiple coordinators, RabbitMQ clustering,
  broker failover, and distributed storage are not tested.
- The broker runs on the same host, so a publisher confirm costs a local round
  trip. Assignments are published one at a time, so a remote broker would lower
  throughput.
- RabbitMQ management sampling at 100 ms perturbs the coordinator-harness
  process and cannot observe shorter queue spikes.
- Worker utilization measures only deterministic task-body wall time. It is
  not worker-process CPU utilization.
- At-least-once extra executions are included in worker busy time but excluded
  from authoritative completion throughput.
- Recovery timing is assigned to TF-0708, overload behavior to TF-0709, and
  neither is established by this report.
- No target RPS or latency SLO existed for TF-0707, and none is inferred from
  this single-host experiment. These numbers are reproducible evidence for
  this exact harness and revision, not a production sizing recommendation.
