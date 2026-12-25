package server.db;

import server.db.JobStateStore.ResumableJobState;
import server.db.JobStateStore.ResumableTaskState;
import server.db.JobStateStore.TaskAttemptOutcome;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static server.db.PayloadJson.fromJson;
import static server.db.SqliteTransaction.commit;
import static server.db.SqliteTransaction.rollBack;

/**
 * Loads the jobs that were unfinished when the coordinator stopped, and frees
 * their tasks for a new assignment or fails them.
 */
final class StartupRecoveryTransaction {
    private final Connection conn;
    private final TaskTable tasks;
    private final TaskAttemptTable attempts;

    StartupRecoveryTransaction(Connection conn, TaskTable tasks, TaskAttemptTable attempts) {
        this.conn = conn;
        this.tasks = tasks;
        this.attempts = attempts;
    }

    List<ResumableJobState> loadUnfinishedJobs() throws SQLException {
        List<ResumableJobState> jobs = new ArrayList<>();
        String sql = """
                SELECT *
                FROM jobs
                WHERE status IN ('RUNNING', 'FINALIZING')
                ORDER BY submitted_at ASC
                """;
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String jobId = rs.getString("job_id");
                jobs.add(new ResumableJobState(
                        jobId,
                        rs.getString("task_type"),
                        rs.getString("requester_node_id"),
                        rs.getString("requester_token_hash"),
                        rs.getString("requester_identity_key"),
                        rs.getString("parameter"),
                        loadTasksForResume(jobId)
                ));
            }
        }
        return jobs;
    }

    private List<ResumableTaskState> loadTasksForResume(String jobId) throws SQLException {
        List<ResumableTaskState> tasks = new ArrayList<>();
        String sql = """
                SELECT task_id,
                       status,
                       payload_json,
                       result_payload_json,
                       retry_count,
                       assigned_peer_id,
                       started_at,
                       lease_owner_id,
                       lease_expires_at,
                       attempt_number,
                       assignment_id
                FROM tasks
                WHERE job_id=?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, jobId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    tasks.add(new ResumableTaskState(
                            rs.getString("task_id"),
                            rs.getString("status"),
                            fromJson(rs.getString("payload_json")),
                            fromJson(rs.getString("result_payload_json")),
                            rs.getInt("retry_count"),
                            rs.getString("assigned_peer_id"),
                            rs.getLong("started_at"),
                            rs.getString("lease_owner_id"),
                            rs.getLong("lease_expires_at"),
                            rs.getInt("attempt_number"),
                            rs.getString("assignment_id"),
                            rs.getString("result_payload_json") != null
                    ));
                }
            }
        }
        return tasks.stream()
                .sorted((left, right) -> TaskTable.compareTaskIds(left.taskId(), right.taskId()))
                .toList();
    }

    boolean failRunningJob(String jobId, long completedAt) throws SQLException {
        String failAttemptsSql = """
                UPDATE task_attempts
                SET outcome='JOB_FAILED',
                    finished_at=?,
                    duration_ms=MAX(0, ? - started_at),
                    failure_reason='coordinator_startup_reconciliation'
                WHERE outcome='RUNNING'
                  AND job_id=?
                """;
        String failTasksSql = """
                UPDATE tasks
                SET status='FAILED',
                    completed_at=?,
                    lease_owner_id='',
                    lease_expires_at=0
                WHERE status NOT IN ('COMPLETED', 'FAILED')
                  AND job_id=?
                """;
        String failJobSql = """
                UPDATE jobs
                SET status='FAILED', completed_at=?
                WHERE job_id=? AND status IN ('RUNNING', 'FINALIZING')
                """;
        return SqliteTransaction.run(conn, () -> {
            try (PreparedStatement failAttempts = conn.prepareStatement(failAttemptsSql);
                 PreparedStatement failTasks = conn.prepareStatement(failTasksSql);
                 PreparedStatement failJob = conn.prepareStatement(failJobSql)) {
                failAttempts.setLong(1, completedAt);
                failAttempts.setLong(2, completedAt);
                failAttempts.setString(3, jobId);
                failAttempts.executeUpdate();

                failTasks.setLong(1, completedAt);
                failTasks.setString(2, jobId);
                failTasks.executeUpdate();

                failJob.setLong(1, completedAt);
                failJob.setString(2, jobId);
                return commit(failJob.executeUpdate() > 0);
            }
        });
    }

    boolean resetTask(String taskId, int lastAssignmentAttemptNumber) throws SQLException {
        String sql = """
                UPDATE tasks
                SET status='PENDING',
                    assigned_peer_id=NULL,
                    assignment_id=NULL,
                    attempt_number=MAX(attempt_number, ?),
                    started_at=NULL,
                    completed_at=NULL,
                    duration_ms=NULL,
                    lease_owner_id='',
                    lease_expires_at=0
                WHERE task_id=? AND status IN ('PENDING', 'ASSIGNED')
                """;
        return SqliteTransaction.run(conn, () -> {
            if ("ASSIGNED".equals(tasks.status(taskId))
                    && !closeRunningAttempt(taskId, System.currentTimeMillis(), "coordinator_restart")) {
                return rollBack(false);
            }
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setInt(1, Math.max(0, lastAssignmentAttemptNumber));
                ps.setString(2, taskId);
                return ps.executeUpdate() > 0 ? commit(true) : rollBack(false);
            }
        });
    }

    boolean releaseExpiredLease(String taskId,
                                long releasedAt,
                                int lastAssignmentAttemptNumber) throws SQLException {
        String sql = """
                UPDATE tasks
                SET status='PENDING',
                    assigned_peer_id=NULL,
                    assignment_id=NULL,
                    attempt_number=MAX(attempt_number, ?),
                    started_at=NULL,
                    completed_at=NULL,
                    duration_ms=NULL,
                    lease_owner_id='',
                    lease_expires_at=0
                WHERE task_id=?
                  AND status='ASSIGNED'
                  AND (lease_expires_at<=0 OR lease_expires_at<=?)
                """;
        return SqliteTransaction.run(conn, () -> {
            if (!closeRunningAttempt(taskId, releasedAt, "lease_expired")) {
                return rollBack(false);
            }
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setInt(1, Math.max(0, lastAssignmentAttemptNumber));
                ps.setString(2, taskId);
                ps.setLong(3, releasedAt);
                return ps.executeUpdate() > 0 ? commit(true) : rollBack(false);
            }
        });
    }

    /** True if there is no running attempt left, also if there never was one. */
    private boolean closeRunningAttempt(String taskId, long finishedAt, String reason) throws SQLException {
        return !attempts.hasRunning(taskId)
                || attempts.finishNewestRunning(taskId, finishedAt, TaskAttemptOutcome.RETRY_SCHEDULED, reason);
    }
}
