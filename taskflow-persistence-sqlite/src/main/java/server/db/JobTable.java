package server.db;

import server.db.DatabaseManager.JobRecord;
import server.db.JobStateStore.CompletedJobResultState;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

import static server.db.PayloadJson.fromJson;
import static server.db.PayloadJson.toJson;

/**
 * Statements on the {@code jobs} table.
 *
 * <p>They never end the caller's transaction. Called without one, each statement
 * commits on its own.</p>
 */
final class JobTable {
    private final Connection conn;

    JobTable(Connection conn) {
        this.conn = conn;
    }

    /** Returns an empty text for an unknown job. */
    String status(String jobId) throws SQLException {
        String sql = "SELECT status FROM jobs WHERE job_id=?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, jobId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString("status") : "";
            }
        }
    }

    /** Completes a job only if every one of its tasks has a stored result. */
    boolean markCompleted(String jobId,
                          Object resultPayload,
                          long completedAt) throws SQLException {
        String sql = """
                UPDATE jobs
                SET status='COMPLETED',
                    completed_at=?,
                    result_payload_json=?
                WHERE job_id=?
                  AND status IN ('RUNNING', 'FINALIZING')
                  AND file_count > 0
                  AND file_count = (
                      SELECT COUNT(*) FROM tasks WHERE tasks.job_id=jobs.job_id
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM tasks
                      WHERE tasks.job_id=jobs.job_id
                        AND (
                            tasks.status<>'COMPLETED'
                            OR tasks.result_payload_json IS NULL
                        )
                  )
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, completedAt);
            ps.setString(2, toJson(resultPayload));
            ps.setString(3, jobId);
            return ps.executeUpdate() > 0;
        }
    }

    boolean markFailed(String jobId, long completedAt) throws SQLException {
        String sql = "UPDATE jobs SET status='FAILED', completed_at=? WHERE job_id=? AND status='RUNNING'";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, completedAt);
            ps.setString(2, jobId);
            return ps.executeUpdate() > 0;
        }
    }

    void readNewestFirst(Consumer<JobRecord> jobs) throws SQLException {
        String sql = "SELECT * FROM jobs ORDER BY submitted_at DESC";
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                jobs.accept(new JobRecord(
                        rs.getString("job_id"),
                        rs.getString("task_type"),
                        rs.getString("requester_node_id"),
                        rs.getString("status"),
                        rs.getLong("submitted_at"),
                        rs.getLong("completed_at"),
                        rs.getInt("file_count")
                ));
            }
        }
    }

    /** Empty unless the job is completed and all its task results are there. */
    Optional<CompletedJobResultState> loadCompletedResult(String jobId) throws SQLException {
        String jobSql = """
                SELECT task_type, file_count, requester_token_hash, requester_identity_key, result_payload_json
                FROM jobs
                WHERE job_id=? AND status='COMPLETED'
                """;
        try (PreparedStatement jobStatement = conn.prepareStatement(jobSql)) {
            jobStatement.setString(1, jobId);
            try (ResultSet jobResult = jobStatement.executeQuery()) {
                if (!jobResult.next()) {
                    return Optional.empty();
                }

                String taskType = jobResult.getString("task_type");
                int expectedTasks = jobResult.getInt("file_count");
                if (expectedTasks <= 0) {
                    return Optional.empty();
                }

                List<TaskResultSnapshot> taskResults = loadCompletedTaskResults(jobId);
                if (taskResults.size() != expectedTasks) {
                    return Optional.empty();
                }

                return Optional.of(new CompletedJobResultState(
                        jobId,
                        taskType,
                        jobResult.getString("requester_token_hash"),
                        jobResult.getString("requester_identity_key"),
                        completedResultPayload(jobResult.getString("result_payload_json"), taskResults),
                        inTaskOrder(taskResults)
                ));
            }
        }
    }

    private static Object completedResultPayload(String resultPayloadJson, List<TaskResultSnapshot> taskResults) {
        Object resultPayload = fromJson(resultPayloadJson);
        return resultPayload != null ? resultPayload : inTaskOrder(taskResults);
    }

    private static List<Object> inTaskOrder(List<TaskResultSnapshot> taskResults) {
        return taskResults.stream()
                .sorted((left, right) -> TaskTable.compareTaskIds(left.taskId(), right.taskId()))
                .map(TaskResultSnapshot::resultPayload)
                .toList();
    }

    private List<TaskResultSnapshot> loadCompletedTaskResults(String jobId) throws SQLException {
        List<TaskResultSnapshot> tasks = new ArrayList<>();
        String taskSql = """
                SELECT task_id, status, result_payload_json
                FROM tasks
                WHERE job_id=?
                """;
        try (PreparedStatement taskStatement = conn.prepareStatement(taskSql)) {
            taskStatement.setString(1, jobId);
            try (ResultSet taskResult = taskStatement.executeQuery()) {
                while (taskResult.next()) {
                    String status = taskResult.getString("status");
                    String resultPayloadJson = taskResult.getString("result_payload_json");
                    if (!"COMPLETED".equals(status) || resultPayloadJson == null) {
                        return List.of();
                    }
                    tasks.add(new TaskResultSnapshot(
                            taskResult.getString("task_id"),
                            fromJson(resultPayloadJson)
                    ));
                }
            }
        }
        return tasks;
    }

    int deleteOldestFinished(long finishedBefore) throws SQLException {
        String sql = """
                DELETE FROM jobs
                WHERE job_id = (
                    SELECT job_id
                    FROM jobs
                    WHERE status IN ('COMPLETED', 'FAILED')
                      AND completed_at < ?
                    ORDER BY completed_at
                    LIMIT 1
                )
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, finishedBefore);
            return ps.executeUpdate();
        }
    }

    private record TaskResultSnapshot(String taskId, Object resultPayload) {
    }
}
