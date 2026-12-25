package server.db;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static server.db.DatabaseManager.CURRENT_SCHEMA_VERSION;
import static server.db.SqliteTransaction.commit;
import static server.db.SqliteTransaction.rollBack;

/**
 * Creates the tables of a new database, upgrades an older one, and refuses a
 * database this version cannot use.
 *
 * <p>All of it is one transaction, so a failed upgrade is rolled back as a
 * whole.</p>
 */
final class SqliteSchema {
    private static final int ASSIGNMENT_IDENTITY_SCHEMA_VERSION = 10;
    private static final int FINALIZATION_INTENT_SCHEMA_VERSION = 11;

    private final Connection conn;

    SqliteSchema(Connection conn) {
        this.conn = conn;
    }

    void createOrUpgrade() throws SQLException {
        SqliteTransaction.run(conn, () -> {
            createSchemaVersionTable();
            int version = readVersion();
            if (version > CURRENT_SCHEMA_VERSION) {
                throw new SQLException("Database schema version " + version
                        + " is newer than supported version " + CURRENT_SCHEMA_VERSION);
            }

            createJobsTable();
            ensureJobsTableColumns();
            if (tableExists("tasks")) {
                if (!tasksHaveJobForeignKey()) {
                    migrateTasksTableToForeignKey();
                }
                ensureTasksTableColumns();
            } else {
                createTasksTable();
            }
            createTaskAttemptsTable();
            if (version < ASSIGNMENT_IDENTITY_SCHEMA_VERSION) {
                migrateAssignmentIdentitySchema();
            }
            createPeerRegistryTable();
            createBrokerOutboxTable();
            createOrphanOutputGcFailuresTable();
            createQueryIndexes();
            if (version < FINALIZATION_INTENT_SCHEMA_VERSION) {
                migrateFinalizationIntentSchema();
            }

            writeVersion(CURRENT_SCHEMA_VERSION);
            validateCurrentSchema();
            return commit(null);
        });
    }

    int readVersion() throws SQLException {
        String sql = "SELECT version FROM schema_version WHERE id=1";
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            if (!rs.next()) {
                return 0;
            }
            return rs.getInt("version");
        }
    }

    /**
     * Touches the single version row in a transaction that is always rolled
     * back, so the check leaves no change behind.
     */
    boolean acceptsWrites() throws SQLException {
        if (!conn.getAutoCommit()) {
            return false;
        }
        return SqliteTransaction.run(conn, () -> {
            try (PreparedStatement ps = conn.prepareStatement("""
                    UPDATE schema_version
                    SET applied_at = applied_at
                    WHERE id = 1
                    """)) {
                return rollBack(ps.executeUpdate() == 1);
            }
        });
    }

    private void createSchemaVersionTable() throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS schema_version (
                    id         INTEGER PRIMARY KEY CHECK (id = 1),
                    version    INTEGER NOT NULL CHECK (version >= 0),
                    applied_at INTEGER NOT NULL
                )
            """);
        }
    }

    private void createJobsTable() throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id           TEXT    PRIMARY KEY,
                    task_type        TEXT    NOT NULL,
                    requester_node_id TEXT   NOT NULL,
                    requester_token_hash TEXT NOT NULL DEFAULT '',
                    requester_identity_key TEXT NOT NULL DEFAULT '',
                    status           TEXT    NOT NULL DEFAULT 'RUNNING',
                    submitted_at     INTEGER NOT NULL,
                    completed_at     INTEGER,
                    file_count       INTEGER NOT NULL,
                    parameter        TEXT    NOT NULL DEFAULT '',
                    request_hash     TEXT    NOT NULL DEFAULT '',
                    result_payload_json TEXT
                )
            """);
        }
    }

    private void createTasksTable() throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("""
                CREATE TABLE tasks (
                    task_id          TEXT    PRIMARY KEY,
                    job_id           TEXT    NOT NULL,
                    assigned_peer_id TEXT,
                    status           TEXT    NOT NULL DEFAULT 'PENDING',
                    started_at       INTEGER,
                    completed_at     INTEGER,
                    duration_ms      INTEGER,
                    retry_count      INTEGER NOT NULL DEFAULT 0,
                    attempt_number   INTEGER NOT NULL DEFAULT 0,
                    assignment_id    TEXT,
                    payload_json     TEXT,
                    result_payload_json TEXT,
                    lease_owner_id   TEXT    NOT NULL DEFAULT '',
                    lease_expires_at INTEGER NOT NULL DEFAULT 0,
                    FOREIGN KEY(job_id) REFERENCES jobs(job_id) ON DELETE CASCADE
                )
            """);
        }
    }

    private void createPeerRegistryTable() throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS peer_registry (
                    peer_id                   TEXT    PRIMARY KEY,
                    runtime_type              TEXT    NOT NULL DEFAULT 'PEER',
                    transport                 TEXT    NOT NULL DEFAULT 'UNKNOWN',
                    supported_task_types_json TEXT    NOT NULL DEFAULT '[]',
                    first_seen_at             INTEGER NOT NULL,
                    last_heartbeat_at         INTEGER NOT NULL DEFAULT 0,
                    last_disconnected_at      INTEGER NOT NULL DEFAULT 0,
                    status                    TEXT    NOT NULL,
                    completed_tasks           INTEGER NOT NULL DEFAULT 0,
                    failed_tasks              INTEGER NOT NULL DEFAULT 0,
                    latency_ewma_ms           INTEGER NOT NULL DEFAULT 0,
                    task_duration_ewma_ms     INTEGER NOT NULL DEFAULT 0
                )
            """);
        }
    }

    private void createTaskAttemptsTable() throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS task_attempts (
                    attempt_id     INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id         TEXT    NOT NULL,
                    task_id        TEXT    NOT NULL,
                    attempt_number INTEGER NOT NULL,
                    assignment_id  TEXT,
                    peer_id        TEXT    NOT NULL,
                    started_at     INTEGER NOT NULL,
                    lease_expires_at INTEGER NOT NULL DEFAULT 0,
                    finished_at    INTEGER,
                    duration_ms    INTEGER,
                    outcome        TEXT    NOT NULL DEFAULT 'RUNNING',
                    failure_reason TEXT    NOT NULL DEFAULT '',
                    UNIQUE(task_id, attempt_number),
                    FOREIGN KEY(job_id) REFERENCES jobs(job_id) ON DELETE CASCADE,
                    FOREIGN KEY(task_id) REFERENCES tasks(task_id) ON DELETE CASCADE
                )
            """);
        }
    }

    private void createBrokerOutboxTable() throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS broker_outbox (
                    outbox_id       INTEGER PRIMARY KEY AUTOINCREMENT,
                    route           TEXT    NOT NULL,
                    peer_node_id    TEXT    NOT NULL DEFAULT '',
                    from_node_id    TEXT    NOT NULL,
                    message_type    TEXT    NOT NULL,
                    message_json    TEXT    NOT NULL,
                    created_at      INTEGER NOT NULL,
                    published_at    INTEGER,
                    attempt_count   INTEGER NOT NULL DEFAULT 0,
                    last_attempt_at INTEGER NOT NULL DEFAULT 0,
                    last_error      TEXT    NOT NULL DEFAULT ''
                )
            """);
        }
    }

    private void createOrphanOutputGcFailuresTable() throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS orphan_output_gc_failures (
                    object_key      TEXT    PRIMARY KEY,
                    first_failed_at INTEGER NOT NULL,
                    last_attempt_at INTEGER NOT NULL,
                    attempt_count   INTEGER NOT NULL CHECK(attempt_count > 0),
                    last_error      TEXT    NOT NULL DEFAULT ''
                )
            """);
            stmt.execute("""
                CREATE INDEX IF NOT EXISTS idx_orphan_output_gc_retry
                ON orphan_output_gc_failures(last_attempt_at, object_key)
            """);
        }
    }

    private void createQueryIndexes() throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("""
                CREATE INDEX IF NOT EXISTS idx_tasks_job_id
                ON tasks(job_id)
            """);
            stmt.execute("""
                CREATE INDEX IF NOT EXISTS idx_task_attempts_job_id
                ON task_attempts(job_id)
            """);
            stmt.execute("""
                CREATE INDEX IF NOT EXISTS idx_broker_outbox_pending
                ON broker_outbox(created_at, outbox_id)
                WHERE published_at IS NULL
            """);
            stmt.execute("""
                CREATE INDEX IF NOT EXISTS idx_jobs_finished
                ON jobs(completed_at)
                WHERE status IN ('COMPLETED', 'FAILED')
            """);
            stmt.execute("""
                CREATE INDEX IF NOT EXISTS idx_broker_outbox_published
                ON broker_outbox(published_at)
                WHERE published_at IS NOT NULL
            """);
        }
    }

    private void ensureJobsTableColumns() throws SQLException {
        if (!columnExists("jobs", "parameter")) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE jobs ADD COLUMN parameter TEXT NOT NULL DEFAULT ''");
            }
        }
        if (!columnExists("jobs", "requester_token_hash")) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE jobs ADD COLUMN requester_token_hash TEXT NOT NULL DEFAULT ''");
            }
        }
        if (!columnExists("jobs", "requester_identity_key")) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE jobs ADD COLUMN requester_identity_key TEXT NOT NULL DEFAULT ''");
            }
        }
        if (!columnExists("jobs", "result_payload_json")) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE jobs ADD COLUMN result_payload_json TEXT");
            }
        }
        if (!columnExists("jobs", "request_hash")) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE jobs ADD COLUMN request_hash TEXT NOT NULL DEFAULT ''");
            }
        }
    }

    private void ensureTasksTableColumns() throws SQLException {
        if (!columnExists("tasks", "payload_json")) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE tasks ADD COLUMN payload_json TEXT");
            }
        }
        if (!columnExists("tasks", "result_payload_json")) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE tasks ADD COLUMN result_payload_json TEXT");
            }
        }
        if (!columnExists("tasks", "lease_owner_id")) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE tasks ADD COLUMN lease_owner_id TEXT NOT NULL DEFAULT ''");
            }
        }
        if (!columnExists("tasks", "lease_expires_at")) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE tasks ADD COLUMN lease_expires_at INTEGER NOT NULL DEFAULT 0");
            }
        }
    }

    private void migrateAssignmentIdentitySchema() throws SQLException {
        if (!columnExists("tasks", "attempt_number")) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE tasks ADD COLUMN attempt_number INTEGER NOT NULL DEFAULT 0");
            }
        }
        if (!columnExists("tasks", "assignment_id")) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE tasks ADD COLUMN assignment_id TEXT");
            }
        }
        if (!columnExists("task_attempts", "assignment_id")) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE task_attempts ADD COLUMN assignment_id TEXT");
            }
        }
        if (!columnExists("task_attempts", "lease_expires_at")) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE task_attempts ADD COLUMN lease_expires_at INTEGER NOT NULL DEFAULT 0");
            }
        }
    }

    private void migrateFinalizationIntentSchema() throws SQLException {
        String sql = """
                UPDATE jobs
                SET status='FINALIZING'
                WHERE status='RUNNING'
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
        try (Statement stmt = conn.createStatement()) {
            stmt.executeUpdate(sql);
        }
    }

    private void migrateTasksTableToForeignKey() throws SQLException {
        int orphanRows = countOrphanTasks();
        if (orphanRows > 0) {
            throw new SQLException("Cannot migrate task schema because " + orphanRows + " orphan task rows exist.");
        }

        String backupTable = "tasks_without_fk_migration";
        if (tableExists(backupTable)) {
            throw new SQLException("Cannot migrate task schema because migration backup table already exists.");
        }

        boolean hasPayloadJson = columnExists("tasks", "payload_json");
        boolean hasResultPayloadJson = columnExists("tasks", "result_payload_json");
        boolean hasLeaseOwnerId = columnExists("tasks", "lease_owner_id");
        boolean hasLeaseExpiresAt = columnExists("tasks", "lease_expires_at");
        boolean hasAttemptNumber = columnExists("tasks", "attempt_number");
        boolean hasAssignmentId = columnExists("tasks", "assignment_id");

        try (Statement stmt = conn.createStatement()) {
            stmt.execute("ALTER TABLE tasks RENAME TO " + backupTable);
        }
        createTasksTable();
        String payloadJsonExpression = hasPayloadJson ? "payload_json" : "NULL";
        String resultPayloadJsonExpression = hasResultPayloadJson ? "result_payload_json" : "NULL";
        String leaseOwnerIdExpression = hasLeaseOwnerId ? "lease_owner_id" : "''";
        String leaseExpiresAtExpression = hasLeaseExpiresAt ? "lease_expires_at" : "0";
        String attemptNumberExpression = hasAttemptNumber ? "attempt_number" : "0";
        String assignmentIdExpression = hasAssignmentId ? "assignment_id" : "NULL";
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("""
                INSERT INTO tasks(
                    task_id,
                    job_id,
                    assigned_peer_id,
                    status,
                    started_at,
                    completed_at,
                    duration_ms,
                    retry_count,
                    payload_json,
                    result_payload_json,
                    lease_owner_id,
                    lease_expires_at,
                    attempt_number,
                    assignment_id
                )
                SELECT
                    task_id,
                    job_id,
                    assigned_peer_id,
                    status,
                    started_at,
                    completed_at,
                    duration_ms,
                    retry_count,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s
                FROM tasks_without_fk_migration
            """.formatted(
                    payloadJsonExpression,
                    resultPayloadJsonExpression,
                    leaseOwnerIdExpression,
                    leaseExpiresAtExpression,
                    attemptNumberExpression,
                    assignmentIdExpression
            ));
            stmt.execute("DROP TABLE " + backupTable);
        }
    }

    private void writeVersion(int version) throws SQLException {
        String sql = """
                INSERT INTO schema_version(id, version, applied_at)
                VALUES(1, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    version=excluded.version,
                    applied_at=excluded.applied_at
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, version);
            ps.setLong(2, System.currentTimeMillis());
            ps.executeUpdate();
        }
    }

    private boolean tableExists(String tableName) throws SQLException {
        String sql = "SELECT name FROM sqlite_master WHERE type='table' AND name=?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private boolean indexExists(String indexName) throws SQLException {
        String sql = "SELECT name FROM sqlite_master WHERE type='index' AND name=?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, indexName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private boolean columnExists(String tableName, String columnName) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("PRAGMA table_info(" + tableName + ")")) {
            while (rs.next()) {
                if (columnName.equals(rs.getString("name"))) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean tasksHaveJobForeignKey() throws SQLException {
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery("PRAGMA foreign_key_list(tasks)")) {
            while (rs.next()) {
                if ("jobs".equals(rs.getString("table"))
                        && "job_id".equals(rs.getString("from"))
                        && "job_id".equals(rs.getString("to"))) {
                    return true;
                }
            }
        }
        return false;
    }

    private int countOrphanTasks() throws SQLException {
        String sql = """
                SELECT COUNT(*)
                FROM tasks
                WHERE NOT EXISTS (
                    SELECT 1 FROM jobs WHERE jobs.job_id = tasks.job_id
                )
                """;
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            return rs.next() ? rs.getInt(1) : 0;
        }
    }

    private void validateCurrentSchema() throws SQLException {
        int version = readVersion();
        if (version != CURRENT_SCHEMA_VERSION) {
            throw new SQLException("Database schema version " + version
                    + " does not match supported version " + CURRENT_SCHEMA_VERSION);
        }
        if (!tasksHaveJobForeignKey()) {
            throw new SQLException("Database schema is missing tasks.job_id foreign-key enforcement.");
        }
        if (!columnExists("jobs", "parameter")) {
            throw new SQLException("Database schema is missing jobs.parameter.");
        }
        if (!columnExists("jobs", "requester_token_hash")) {
            throw new SQLException("Database schema is missing jobs.requester_token_hash.");
        }
        if (!columnExists("jobs", "requester_identity_key")) {
            throw new SQLException("Database schema is missing jobs.requester_identity_key.");
        }
        if (!columnExists("jobs", "result_payload_json")) {
            throw new SQLException("Database schema is missing jobs.result_payload_json.");
        }
        if (!columnExists("jobs", "request_hash")) {
            throw new SQLException("Database schema is missing jobs.request_hash.");
        }
        if (!columnExists("tasks", "payload_json")
                || !columnExists("tasks", "result_payload_json")
                || !columnExists("tasks", "lease_owner_id")
                || !columnExists("tasks", "lease_expires_at")
                || !columnExists("tasks", "attempt_number")
                || !columnExists("tasks", "assignment_id")) {
            throw new SQLException("Database schema is missing persisted task payload columns.");
        }
        if (!tableExists("task_attempts")) {
            throw new SQLException("Database schema is missing task_attempts table.");
        }
        if (!columnExists("task_attempts", "job_id")
                || !columnExists("task_attempts", "task_id")
                || !columnExists("task_attempts", "attempt_number")
                || !columnExists("task_attempts", "assignment_id")
                || !columnExists("task_attempts", "peer_id")
                || !columnExists("task_attempts", "started_at")
                || !columnExists("task_attempts", "lease_expires_at")
                || !columnExists("task_attempts", "finished_at")
                || !columnExists("task_attempts", "duration_ms")
                || !columnExists("task_attempts", "outcome")
                || !columnExists("task_attempts", "failure_reason")) {
            throw new SQLException("Database schema is missing task attempt history columns.");
        }
        if (!tableExists("peer_registry")) {
            throw new SQLException("Database schema is missing peer_registry table.");
        }
        if (!columnExists("peer_registry", "runtime_type")
                || !columnExists("peer_registry", "transport")
                || !columnExists("peer_registry", "supported_task_types_json")
                || !columnExists("peer_registry", "first_seen_at")
                || !columnExists("peer_registry", "last_heartbeat_at")
                || !columnExists("peer_registry", "last_disconnected_at")
                || !columnExists("peer_registry", "status")
                || !columnExists("peer_registry", "completed_tasks")
                || !columnExists("peer_registry", "failed_tasks")
                || !columnExists("peer_registry", "latency_ewma_ms")
                || !columnExists("peer_registry", "task_duration_ewma_ms")) {
            throw new SQLException("Database schema is missing peer registry metadata columns.");
        }
        if (!tableExists("broker_outbox")) {
            throw new SQLException("Database schema is missing broker_outbox table.");
        }
        if (!columnExists("broker_outbox", "route")
                || !columnExists("broker_outbox", "peer_node_id")
                || !columnExists("broker_outbox", "from_node_id")
                || !columnExists("broker_outbox", "message_type")
                || !columnExists("broker_outbox", "message_json")
                || !columnExists("broker_outbox", "created_at")
                || !columnExists("broker_outbox", "published_at")
                || !columnExists("broker_outbox", "attempt_count")
                || !columnExists("broker_outbox", "last_attempt_at")
                || !columnExists("broker_outbox", "last_error")) {
            throw new SQLException("Database schema is missing broker outbox columns.");
        }
        if (!tableExists("orphan_output_gc_failures")
                || !columnExists("orphan_output_gc_failures", "object_key")
                || !columnExists("orphan_output_gc_failures", "first_failed_at")
                || !columnExists("orphan_output_gc_failures", "last_attempt_at")
                || !columnExists("orphan_output_gc_failures", "attempt_count")
                || !columnExists("orphan_output_gc_failures", "last_error")) {
            throw new SQLException(
                    "Database schema is missing orphan-output GC failure columns."
            );
        }
        if (!indexExists("idx_tasks_job_id")
                || !indexExists("idx_task_attempts_job_id")
                || !indexExists("idx_broker_outbox_pending")
                || !indexExists("idx_jobs_finished")
                || !indexExists("idx_broker_outbox_published")) {
            throw new SQLException(
                    "Database schema is missing required query indexes."
            );
        }
        if (countInvalidFinalizingJobs() > 0) {
            throw new SQLException(
                    "Database contains a FINALIZING job without a complete authoritative task set."
            );
        }
    }

    private int countInvalidFinalizingJobs() throws SQLException {
        String sql = """
                SELECT COUNT(*)
                FROM jobs
                WHERE status='FINALIZING'
                  AND (
                      file_count <= 0
                      OR file_count <> (
                          SELECT COUNT(*) FROM tasks WHERE tasks.job_id=jobs.job_id
                      )
                      OR EXISTS (
                          SELECT 1
                          FROM tasks
                          WHERE tasks.job_id=jobs.job_id
                            AND (
                                tasks.status<>'COMPLETED'
                                OR tasks.result_payload_json IS NULL
                            )
                      )
                  )
                """;
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            return rs.next() ? rs.getInt(1) : 0;
        }
    }
}
