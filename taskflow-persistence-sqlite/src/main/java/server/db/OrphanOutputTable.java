package server.db;

import objectstore.TaskFlowObjectKeys;
import protocol.PayloadLimits;
import server.db.OrphanOutputStateStore.AttemptOutputClassification;
import server.db.OrphanOutputStateStore.DeletionFailure;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static server.db.PayloadJson.fromJson;

/**
 * Decides which stored output files no task needs, and remembers in the
 * {@code orphan_output_gc_failures} table which of them could not be deleted.
 */
final class OrphanOutputTable {
    private static final int MAX_GC_ERROR_LENGTH = 1_024;

    private final Connection conn;

    OrphanOutputTable(Connection conn) {
        this.conn = conn;
    }

    AttemptOutputClassification classify(TaskFlowObjectKeys.AttemptOutputIdentity identity) throws SQLException {
        String sql = """
                SELECT status, attempt_number, assignment_id, result_payload_json
                FROM tasks
                WHERE job_id=? AND task_id=?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, identity.jobId());
            ps.setString(2, identity.taskId());
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return AttemptOutputClassification.ORPHAN_CANDIDATE;
                }

                String resultJson = rs.getString("result_payload_json");
                if (resultJson != null) {
                    Object resultPayload = fromJson(resultJson);
                    boolean authoritative = PayloadLimits.objectReferences(resultPayload)
                            .stream()
                            .anyMatch(reference -> identity.key().equals(reference.key()));
                    if (authoritative) {
                        return AttemptOutputClassification.AUTHORITATIVE;
                    }
                }

                boolean active = "ASSIGNED".equals(rs.getString("status"))
                        && identity.attemptNumber() == rs.getInt("attempt_number")
                        && Objects.equals(
                                identity.assignmentId(),
                                rs.getString("assignment_id")
                        );
                return active
                        ? AttemptOutputClassification.ACTIVE
                        : AttemptOutputClassification.ORPHAN_CANDIDATE;
            }
        }
    }

    List<DeletionFailure> loadDeletionFailures(int limit) throws SQLException {
        String sql = """
                SELECT object_key,
                       first_failed_at,
                       last_attempt_at,
                       attempt_count,
                       last_error
                FROM orphan_output_gc_failures
                ORDER BY last_attempt_at, object_key
                LIMIT ?
                """;
        List<DeletionFailure> failures = new ArrayList<>(limit);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    failures.add(new DeletionFailure(
                            rs.getString("object_key"),
                            rs.getLong("first_failed_at"),
                            rs.getLong("last_attempt_at"),
                            rs.getInt("attempt_count"),
                            rs.getString("last_error")
                    ));
                }
            }
        }
        return failures;
    }

    boolean recordDeletionFailure(String objectKey, long failedAt, String error) throws SQLException {
        long normalizedFailedAt = Math.max(0L, failedAt);
        String sql = """
                INSERT INTO orphan_output_gc_failures(
                    object_key,
                    first_failed_at,
                    last_attempt_at,
                    attempt_count,
                    last_error
                ) VALUES(?, ?, ?, 1, ?)
                ON CONFLICT(object_key) DO UPDATE SET
                    last_attempt_at=excluded.last_attempt_at,
                    attempt_count=CASE
                        WHEN orphan_output_gc_failures.attempt_count < 2147483647
                        THEN orphan_output_gc_failures.attempt_count + 1
                        ELSE orphan_output_gc_failures.attempt_count
                    END,
                    last_error=excluded.last_error
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, objectKey);
            ps.setLong(2, normalizedFailedAt);
            ps.setLong(3, normalizedFailedAt);
            ps.setString(4, boundedError(error));
            return ps.executeUpdate() == 1;
        }
    }

    boolean clearDeletionFailure(String objectKey) throws SQLException {
        String sql = "DELETE FROM orphan_output_gc_failures WHERE object_key=?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, objectKey);
            return ps.executeUpdate() == 1;
        }
    }

    private static String boundedError(String error) {
        String normalized = error == null ? "" : error;
        return normalized.length() <= MAX_GC_ERROR_LENGTH
                ? normalized
                : normalized.substring(0, MAX_GC_ERROR_LENGTH);
    }
}
