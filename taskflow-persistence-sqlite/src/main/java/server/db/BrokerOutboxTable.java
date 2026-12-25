package server.db;

import com.google.gson.Gson;
import protocol.JobResultMessage;
import protocol.JobResultRequestMessage;
import protocol.JobSubmitMessage;
import protocol.Message;
import protocol.MessageType;
import protocol.PingMessage;
import protocol.PongMessage;
import protocol.TaskAssignMessage;
import protocol.TaskResultMessage;
import server.db.BrokerOutboxStore.OutboxMessage;
import server.db.BrokerOutboxStore.OutboxRecord;
import server.db.BrokerOutboxStore.PendingOutboxMetrics;
import transport.TransportRoute;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Statements on the {@code broker_outbox} table: the messages that still have to
 * reach RabbitMQ, and the ones that did.
 *
 * <p>They run inside the caller's transaction and never end it, so a message is
 * stored together with the state change it announces.</p>
 */
final class BrokerOutboxTable {
    static final String DELETE_OLD_MESSAGES_SQL = """
            DELETE FROM broker_outbox
            WHERE outbox_id IN (
                SELECT outbox_id
                FROM broker_outbox
                WHERE published_at < ?
                UNION ALL
                SELECT outbox_id
                FROM broker_outbox
                WHERE published_at IS NULL
                  AND created_at < ?
                LIMIT ?
            )
            """;
    private static final Gson GSON = new Gson();

    private final Connection conn;

    BrokerOutboxTable(Connection conn) {
        this.conn = conn;
    }

    OutboxRecord insert(OutboxMessage message,
                        long createdAt) throws SQLException {
        String sql = """
                INSERT INTO broker_outbox(
                    route,
                    peer_node_id,
                    from_node_id,
                    message_type,
                    message_json,
                    created_at
                )
                VALUES(?,?,?,?,?,?)
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql, Statement.RETURN_GENERATED_KEYS)) {
            ps.setString(1, message.route().name());
            ps.setString(2, message.peerNodeId());
            ps.setString(3, message.fromNodeId());
            ps.setString(4, message.message().getType());
            ps.setString(5, GSON.toJson(message.message()));
            ps.setLong(6, createdAt);
            if (ps.executeUpdate() <= 0) {
                throw new SQLException("No broker outbox row inserted.");
            }
            try (ResultSet keys = ps.getGeneratedKeys()) {
                if (keys.next()) {
                    return new OutboxRecord(keys.getLong(1), message, createdAt, 0, 0L, "");
                }
            }
        }

        String lastIdSql = "SELECT last_insert_rowid()";
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(lastIdSql)) {
            if (rs.next()) {
                return new OutboxRecord(rs.getLong(1), message, createdAt, 0, 0L, "");
            }
        }
        throw new SQLException("Broker outbox id was not available.");
    }

    /** Finds a stored message with the same receiver and the same content. */
    Optional<OutboxRecord> findExact(OutboxMessage message) throws SQLException {
        if (message == null) {
            return Optional.empty();
        }
        String sql = """
                SELECT
                    outbox_id,
                    route,
                    peer_node_id,
                    from_node_id,
                    message_type,
                    message_json,
                    created_at,
                    attempt_count,
                    last_attempt_at,
                    last_error
                FROM broker_outbox
                WHERE route=?
                  AND peer_node_id=?
                  AND from_node_id=?
                  AND message_type=?
                  AND message_json=?
                ORDER BY outbox_id DESC
                LIMIT 1
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, message.route().name());
            ps.setString(2, message.peerNodeId());
            ps.setString(3, message.fromNodeId());
            ps.setString(4, message.message().getType());
            ps.setString(5, GSON.toJson(message.message()));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next()
                        ? Optional.of(readRecord(rs))
                        : Optional.empty();
            }
        }
    }

    /**
     * Reads the oldest unpublished messages. A row that cannot be read ends the
     * loading with an exception; the caller already has the rows before it.
     */
    void readPending(int limit, Consumer<OutboxRecord> records) throws SQLException {
        int normalizedLimit = limit <= 0 ? 100 : limit;
        String sql = """
                SELECT
                    outbox_id,
                    route,
                    peer_node_id,
                    from_node_id,
                    message_type,
                    message_json,
                    created_at,
                    attempt_count,
                    last_attempt_at,
                    last_error
                FROM broker_outbox
                WHERE published_at IS NULL
                ORDER BY created_at ASC, outbox_id ASC
                LIMIT ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, normalizedLimit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    records.accept(readRecord(rs));
                }
            }
        }
    }

    long countPending() throws SQLException {
        String sql = """
                SELECT COUNT(*) AS pending_count
                FROM broker_outbox
                WHERE published_at IS NULL
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            if (!rs.next()) {
                throw new SQLException("Pending outbox aggregate returned no row.");
            }
            return rs.getLong("pending_count");
        }
    }

    PendingOutboxMetrics observePending() throws SQLException {
        String sql = """
                SELECT
                    COUNT(*) AS pending_count,
                    COALESCE(MIN(created_at), 0) AS oldest_created_at
                FROM broker_outbox
                WHERE published_at IS NULL
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            if (!rs.next()) {
                throw new SQLException("Pending outbox metrics aggregate returned no row.");
            }
            return PendingOutboxMetrics.observed(
                    rs.getLong("pending_count"),
                    rs.getLong("oldest_created_at")
            );
        }
    }

    boolean markPublished(long outboxId, long publishedAt) throws SQLException {
        String sql = """
                UPDATE broker_outbox
                SET published_at=?,
                    last_attempt_at=?,
                    last_error=''
                WHERE outbox_id=? AND published_at IS NULL
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, publishedAt);
            ps.setLong(2, publishedAt);
            ps.setLong(3, outboxId);
            return ps.executeUpdate() > 0;
        }
    }

    boolean markPublishFailed(long outboxId, String error, long attemptedAt) throws SQLException {
        String sql = """
                UPDATE broker_outbox
                SET attempt_count=attempt_count + 1,
                    last_attempt_at=?,
                    last_error=?
                WHERE outbox_id=? AND published_at IS NULL
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, attemptedAt);
            ps.setString(2, error == null ? "" : error);
            ps.setLong(3, outboxId);
            return ps.executeUpdate() > 0;
        }
    }

    int deleteOld(long olderThan, int limit) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(DELETE_OLD_MESSAGES_SQL)) {
            ps.setLong(1, olderThan);
            ps.setLong(2, olderThan);
            ps.setInt(3, limit);
            return ps.executeUpdate();
        }
    }

    private static OutboxRecord readRecord(ResultSet rs) throws SQLException {
        TransportRoute route = transportRouteFromDb(rs.getString("route"));
        Message message = messageFromJson(rs.getString("message_type"), rs.getString("message_json"));
        return new OutboxRecord(
                rs.getLong("outbox_id"),
                new OutboxMessage(
                        route,
                        rs.getString("peer_node_id"),
                        rs.getString("from_node_id"),
                        message
                ),
                rs.getLong("created_at"),
                rs.getInt("attempt_count"),
                rs.getLong("last_attempt_at"),
                rs.getString("last_error")
        );
    }

    private static TransportRoute transportRouteFromDb(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Broker outbox route is missing.");
        }
        return TransportRoute.valueOf(value);
    }

    private static Message messageFromJson(String messageType, String json) {
        if (messageType == null || messageType.isBlank()) {
            throw new IllegalArgumentException("Broker outbox message type is missing.");
        }
        if (json == null || json.isBlank()) {
            throw new IllegalArgumentException("Broker outbox message JSON is missing.");
        }
        return switch (messageType) {
            case MessageType.JOB_SUBMIT -> GSON.fromJson(json, JobSubmitMessage.class);
            case MessageType.JOB_RESULT_REQUEST -> GSON.fromJson(json, JobResultRequestMessage.class);
            case MessageType.TASK_ASSIGN -> GSON.fromJson(json, TaskAssignMessage.class);
            case MessageType.TASK_RESULT -> GSON.fromJson(json, TaskResultMessage.class);
            case MessageType.JOB_RESULT -> GSON.fromJson(json, JobResultMessage.class);
            case MessageType.PING -> GSON.fromJson(json, PingMessage.class);
            case MessageType.PONG -> GSON.fromJson(json, PongMessage.class);
            default -> throw new IllegalArgumentException("Unknown broker outbox message type: " + messageType);
        };
    }
}
