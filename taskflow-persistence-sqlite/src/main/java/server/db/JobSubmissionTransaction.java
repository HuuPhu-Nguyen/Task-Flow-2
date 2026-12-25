package server.db;

import server.db.JobStateStore.JobSubmissionDecision;
import server.db.JobStateStore.JobSubmissionOutcome;
import server.db.JobStateStore.TaskStartupState;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

import static server.db.PayloadJson.toJson;
import static server.db.SqliteTransaction.commit;
import static server.db.SqliteTransaction.rollBack;

/**
 * Stores a new job with all its tasks, or says what the database already holds
 * under the same job ID.
 */
final class JobSubmissionTransaction {
    private final Connection conn;

    JobSubmissionTransaction(Connection conn) {
        this.conn = conn;
    }

    JobSubmissionDecision commitSubmission(String jobId,
                                           String taskType,
                                           String requesterId,
                                           String requesterTokenHash,
                                           String requesterIdentityKey,
                                           String requestHash,
                                           String parameter,
                                           Collection<TaskStartupState> tasks) throws SQLException {
        List<TaskStartupState> taskStates = List.copyOf(tasks);
        String insertJobSql = """
                INSERT INTO jobs(
                    job_id,
                    task_type,
                    requester_node_id,
                    requester_token_hash,
                    requester_identity_key,
                    status,
                    submitted_at,
                    file_count,
                    parameter,
                    request_hash
                )
                VALUES(?,?,?,?,?,?,?,?,?,?)
                """;
        String insertTaskSql = "INSERT INTO tasks(task_id,job_id,status,payload_json) VALUES(?,?,?,?)";
        return SqliteTransaction.run(conn, () -> {
            JobSubmissionDecision existing = classify(
                    jobId,
                    requesterTokenHash,
                    requesterIdentityKey,
                    requestHash
            );
            if (existing.outcome() != JobSubmissionOutcome.NEW_SUBMISSION) {
                return rollBack(existing);
            }

            try (PreparedStatement job = conn.prepareStatement(insertJobSql);
                 PreparedStatement task = conn.prepareStatement(insertTaskSql)) {
                job.setString(1, jobId);
                job.setString(2, taskType);
                job.setString(3, requesterId);
                job.setString(4, requesterTokenHash == null ? "" : requesterTokenHash);
                job.setString(5, requesterIdentityKey == null ? "" : requesterIdentityKey);
                job.setString(6, "RUNNING");
                job.setLong(7, System.currentTimeMillis());
                job.setInt(8, taskStates.size());
                job.setString(9, parameter == null ? "" : parameter);
                job.setString(10, requestHash);
                if (job.executeUpdate() <= 0) {
                    throw new SQLException("No job row inserted.");
                }

                for (TaskStartupState taskState : taskStates) {
                    task.setString(1, taskState.taskId());
                    task.setString(2, jobId);
                    task.setString(3, "PENDING");
                    task.setString(4, toJson(taskState.payload()));
                    if (task.executeUpdate() <= 0) {
                        throw new SQLException("No task row inserted for task " + taskState.taskId());
                    }
                }
            }
            return commit(JobSubmissionDecision.committed(taskType));
        });
    }

    /** Compares the owner first and the request second. Changes nothing. */
    JobSubmissionDecision classify(String jobId,
                                   String requesterTokenHash,
                                   String requesterIdentityKey,
                                   String requestHash) throws SQLException {
        String sql = """
                SELECT task_type,
                       status,
                       requester_token_hash,
                       requester_identity_key,
                       request_hash
                FROM jobs
                WHERE job_id=?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, jobId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return JobSubmissionDecision.newSubmission();
                }

                String status = rs.getString("status");
                String taskType = rs.getString("task_type");
                if (!secureEquals(rs.getString("requester_token_hash"), requesterTokenHash)
                        || !Objects.equals(
                                value(rs.getString("requester_identity_key")),
                                value(requesterIdentityKey)
                        )) {
                    return new JobSubmissionDecision(
                            JobSubmissionOutcome.OWNER_CONFLICT,
                            status,
                            taskType
                    );
                }

                String storedRequestHash = rs.getString("request_hash");
                if (storedRequestHash == null || storedRequestHash.isBlank()) {
                    return new JobSubmissionDecision(
                            JobSubmissionOutcome.LEGACY_CONFLICT,
                            status,
                            taskType
                    );
                }
                if (!secureEquals(storedRequestHash, requestHash)) {
                    return new JobSubmissionDecision(
                            JobSubmissionOutcome.REQUEST_CONFLICT,
                            status,
                            taskType
                    );
                }
                return new JobSubmissionDecision(JobSubmissionOutcome.REPLAY, status, taskType);
            }
        }
    }

    private static boolean secureEquals(String left, String right) {
        return MessageDigest.isEqual(
                value(left).getBytes(StandardCharsets.UTF_8),
                value(right).getBytes(StandardCharsets.UTF_8)
        );
    }

    private static String value(String value) {
        return value == null ? "" : value;
    }
}
