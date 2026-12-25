# Running and Operating TaskFlow

The [quick start](../README.md#quick-start) runs everything in Docker. This page
shows how to run the programs directly on your computer, check on them, and
repair failed messages.

The commands are for PowerShell and start in the repository root. You need Java
21 or newer, Git, and a running Docker Engine for RabbitMQ. On Linux and macOS,
write `./mvnw` instead of `.\mvnw.cmd`, `/` instead of `\` in paths, and
`export NAME=value` instead of `$env:NAME = "value"`.

## One command on Windows

```powershell
.\scripts\demo-rabbitmq.ps1
```

The script builds the project, starts RabbitMQ, one coordinator, and three
participants, converts 12 small pictures, and stops everything again. The
pictures are in `target\demo-results` and the logs in `target\demo-logs`. Add
`-KeepRabbitMq` to leave the broker running, or `-Help` to see every option.

## Start each program yourself

Install the modules first, and again after every code change. Each command below
starts one module and takes the others from the local Maven repository, so
without this step it stops with `Could not find artifact` or runs old code.

```powershell
.\mvnw.cmd -DskipTests install
```

Start the development broker and the coordinator:

```powershell
docker compose up -d rabbitmq
.\mvnw.cmd -pl taskflow-coordinator exec:java
```

In a second window, start a participant that executes tasks:

```powershell
$env:TASKFLOW_PEER_ID = "executor-a"
.\mvnw.cmd -pl taskflow-peer -Pexecutor-runtime exec:java
```

In a third window, submit an image job or a text job:

```powershell
$env:TASKFLOW_PEER_ID = "requester-a"
.\mvnw.cmd -pl taskflow-peer -Psubmitter-runtime exec:java "-Dexec.args=submit image png path\to\input.jpg"
.\mvnw.cmd -pl taskflow-peer -Psubmitter-runtime exec:java "-Dexec.args=submit text csv path\to\notes.txt"
```

The coordinator keeps its jobs in `taskflow.db` in the folder where it starts. If
it cannot open or read that file, it logs `database_unavailable` or
`database_disabled` and exits. Repair the file or put back a copy; deleting it
also deletes every accepted job.

While RabbitMQ is not reachable, the coordinator and the participants keep trying.
If RabbitMQ refuses the login or the virtual host, they exit with an error.

The results are saved under `target\rabbitmq-results\<jobId>`. The desktop app
can submit the same jobs:

```powershell
.\mvnw.cmd -pl taskflow-gui javafx:run
```

If a job fails, `submit` prints the reason and ends with exit code 1. When a task
has used all its attempts, the reason includes the last error, for example
`Could not decode data for input.jpg`.

Without a role profile, a participant uses `combined-runtime` and can both submit
jobs and execute tasks. To run packaged programs without Maven, see
[Release packaging](RELEASE_PACKAGING.md).

Picture and video files of 8 MiB or more need object storage, both before and
after the conversion: a small JPG can become a large PNG. That
[limit](PAYLOAD_STORAGE.md#inline-limit-and-reference-format) can be changed, and
the commands to start the storage are in
[Payload storage](PAYLOAD_STORAGE.md#local-minio-environment).

## Change the settings

[`config/taskflow.example.yml`](../config/taskflow.example.yml) lists the
coordinator's settings with their defaults. Copy it to `config/taskflow.yml` and
edit the copy. Environment variables override the file.

A wrong value ends the program with an error. If the value should be a number, the
error names the setting. Only the two cleanup functions, for old history and for
unused result files, switch themselves off instead and log a warning. A misspelled
setting name is not noticed: the program then uses the default.

A task may run for 15 minutes in one attempt, as long as its executor reports it.
Sixty seconds after the last report, the coordinator assigns the task again. The
job fails after `maxTaskRetries` attempts, 20 by default.

Raise `taskMaxRuntimeMs` before running longer tasks, such as large videos. Two
other limits can then stop the job:

- RabbitMQ takes a task back when an executor has not confirmed it after 30
  minutes. Raise this
  [acknowledgement timeout](https://www.rabbitmq.com/docs/3.13/consumers#acknowledgement-timeout)
  on the broker for longer tasks.
- The `submit` command waits 15 minutes for its whole job. After that it stops
  without saving the result, although the job continues.

Leave `taskTimeoutMs` at 60 seconds or more, because executors report their tasks
every 20 seconds. [ADR 0017](adr/0017-extend-limits-of-reported-tasks.md)
explains the details.

An executor runs several tasks at once. By default it has one capacity unit per
processor; a text file uses 1 unit, a picture 2, and a video 8. If a computer has
too little memory, set `TASKFLOW_EXECUTOR_TOTAL_CAPACITY_UNITS` to a lower number
there.

All results of a job travel in one message. With the default settings, they can
be about 24 MiB of converted files. If a job has more, its user gets an error
instead of the files.
[Large Job Results](PAYLOAD_STORAGE.md#large-job-results) shows what to do.

The coordinator deletes finished jobs and its outgoing messages from
`taskflow.db` after 30 days. A deleted job's result cannot be requested again,
and the same job ID then starts a new job. `TASKFLOW_HISTORY_RETENTION_MS`
changes the time, with one hour as the shortest, and `0` keeps everything. The
file stops growing but does not become smaller.
[ADR 0016](adr/0016-delete-old-history.md) explains the details.

## Check on it

While the coordinator runs, it answers on these local addresses:

```text
http://127.0.0.1:9464/health/live
http://127.0.0.1:9464/health/ready
http://127.0.0.1:9464/metrics
```

The status commands show saved jobs and waiting messages. Run them in the
coordinator's folder, because they read its `taskflow.db`. The install step above
also builds this jar.

```powershell
java -jar taskflow-coordinator\target\taskflow-coordinator-1.0-SNAPSHOT-coordinator-runtime.jar status summary
java -jar taskflow-coordinator\target\taskflow-coordinator-1.0-SNAPSHOT-coordinator-runtime.jar status jobs 20
java -jar taskflow-coordinator\target\taskflow-coordinator-1.0-SNAPSHOT-coordinator-runtime.jar status outbox 20
java -jar taskflow-coordinator\target\taskflow-coordinator-1.0-SNAPSHOT-coordinator-runtime.jar status queues
```

RabbitMQ's own page is at `http://localhost:15672`. The development broker uses
`guest` as user name and password.

The meaning of each answer is in [Coordinator health](HEALTH.md), the event
fields are in [Observability](OBSERVABILITY.md), and the metrics are in
[Observability scope](OBSERVABILITY_SCOPE.md).

## Repair failed messages

An invalid message goes to the dead-letter queue. A message that still fails
after its last retry goes to the quarantine queue. Look at the messages first:

```powershell
.\mvnw.cmd -pl taskflow-peer exec:java "-Dexec.args=dlq inspect 5"
.\mvnw.cmd -pl taskflow-peer exec:java "-Dexec.args=dlq inspect-quarantine 5"
```

After fixing the cause, send one message back to its original queue:

```powershell
.\mvnw.cmd -pl taskflow-peer exec:java "-Dexec.args=dlq redrive 1"
.\mvnw.cmd -pl taskflow-peer exec:java "-Dexec.args=dlq redrive-quarantine 1"
```

[RabbitMQ scope](RABBITMQ_SCOPE.md) explains the retry delays and what each
command keeps or changes.

## Run the tests and measurements

The full test run needs Docker, because some tests start real RabbitMQ and object
storage containers:

```powershell
.\mvnw.cmd test
```

[CI evidence tiers](CI_EVIDENCE_TIERS.md) lists the smaller groups that run on
GitHub. These scripts repeat the four measured reports, and each report explains
its own requirements:

```powershell
.\scripts\verify-correctness-chaos.ps1
.\scripts\verify-scaling.ps1
.\scripts\verify-recovery.ps1
.\scripts\verify-overload.ps1
```
