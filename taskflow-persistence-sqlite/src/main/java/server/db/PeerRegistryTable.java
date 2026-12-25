package server.db;

import com.google.gson.Gson;
import server.registry.PeerMetricsSnapshot;
import server.registry.PeerRegistryRecord;
import server.registry.PeerStatus;
import server.registry.PeerTransport;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

/** Statements on the {@code peer_registry} table: the participants seen so far. */
final class PeerRegistryTable {
    private static final Gson GSON = new Gson();

    private final Connection conn;

    PeerRegistryTable(Connection conn) {
        this.conn = conn;
    }

    boolean upsert(PeerRegistryRecord record) throws SQLException {
        String sql = """
                INSERT INTO peer_registry(
                    peer_id,
                    runtime_type,
                    transport,
                    supported_task_types_json,
                    first_seen_at,
                    last_heartbeat_at,
                    last_disconnected_at,
                    status,
                    completed_tasks,
                    failed_tasks,
                    latency_ewma_ms,
                    task_duration_ewma_ms
                )
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(peer_id) DO UPDATE SET
                    runtime_type=excluded.runtime_type,
                    transport=excluded.transport,
                    supported_task_types_json=excluded.supported_task_types_json,
                    first_seen_at=CASE
                        WHEN peer_registry.first_seen_at > 0 THEN peer_registry.first_seen_at
                        ELSE excluded.first_seen_at
                    END,
                    last_heartbeat_at=MAX(peer_registry.last_heartbeat_at, excluded.last_heartbeat_at),
                    last_disconnected_at=CASE
                        WHEN excluded.last_disconnected_at > 0 THEN excluded.last_disconnected_at
                        ELSE peer_registry.last_disconnected_at
                    END,
                    status=excluded.status,
                    completed_tasks=excluded.completed_tasks,
                    failed_tasks=excluded.failed_tasks,
                    latency_ewma_ms=excluded.latency_ewma_ms,
                    task_duration_ewma_ms=excluded.task_duration_ewma_ms
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            bindPeerRecord(ps, record);
            return ps.executeUpdate() > 0;
        }
    }

    void readOldestFirst(Consumer<PeerRegistryRecord> peers) throws SQLException {
        String sql = """
                SELECT
                    peer_id,
                    runtime_type,
                    transport,
                    supported_task_types_json,
                    first_seen_at,
                    last_heartbeat_at,
                    last_disconnected_at,
                    status,
                    completed_tasks,
                    failed_tasks,
                    latency_ewma_ms,
                    task_duration_ewma_ms
                FROM peer_registry
                ORDER BY first_seen_at ASC, peer_id ASC
                """;
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                peers.accept(new PeerRegistryRecord(
                        rs.getString("peer_id"),
                        rs.getString("runtime_type"),
                        peerTransportFromDb(rs.getString("transport")),
                        taskTypesFromJson(rs.getString("supported_task_types_json")),
                        rs.getLong("first_seen_at"),
                        rs.getLong("last_heartbeat_at"),
                        rs.getLong("last_disconnected_at"),
                        peerStatusFromDb(rs.getString("status")),
                        new PeerMetricsSnapshot(
                                rs.getLong("completed_tasks"),
                                rs.getLong("failed_tasks"),
                                rs.getLong("latency_ewma_ms"),
                                rs.getLong("task_duration_ewma_ms")
                        )
                ));
            }
        }
    }

    private static void bindPeerRecord(PreparedStatement ps, PeerRegistryRecord record) throws SQLException {
        PeerMetricsSnapshot metrics = record.metricsSnapshot();
        ps.setString(1, record.peerId());
        ps.setString(2, record.runtimeType());
        ps.setString(3, record.transport().name());
        ps.setString(4, taskTypesToJson(record.supportedTaskTypes()));
        ps.setLong(5, record.firstSeenAtMillis());
        ps.setLong(6, record.lastHeartbeatAtMillis());
        ps.setLong(7, record.lastDisconnectedAtMillis());
        ps.setString(8, record.status().name());
        ps.setLong(9, metrics.completedTasks());
        ps.setLong(10, metrics.failedTasks());
        ps.setLong(11, metrics.latencyEwmaMs());
        ps.setLong(12, metrics.taskDurationEwmaMs());
    }

    private static String taskTypesToJson(Collection<String> taskTypes) {
        List<String> normalized = PeerRegistryRecord.normalizeTaskTypes(taskTypes).stream()
                .sorted()
                .toList();
        return GSON.toJson(normalized);
    }

    private static Set<String> taskTypesFromJson(String json) {
        if (json == null || json.isBlank()) {
            return Set.of();
        }
        try {
            String[] values = GSON.fromJson(json, String[].class);
            return values == null
                    ? Set.of()
                    : PeerRegistryRecord.normalizeTaskTypes(Arrays.asList(values));
        } catch (RuntimeException ignored) {
            return Set.of();
        }
    }

    private static PeerTransport peerTransportFromDb(String value) {
        if (value == null || value.isBlank()) {
            return PeerTransport.UNKNOWN;
        }
        try {
            return PeerTransport.valueOf(value);
        } catch (IllegalArgumentException ignored) {
            return PeerTransport.UNKNOWN;
        }
    }

    private static PeerStatus peerStatusFromDb(String value) {
        if (value == null || value.isBlank()) {
            return PeerStatus.DISCONNECTED;
        }
        try {
            return PeerStatus.valueOf(value);
        } catch (IllegalArgumentException ignored) {
            return PeerStatus.DISCONNECTED;
        }
    }
}
