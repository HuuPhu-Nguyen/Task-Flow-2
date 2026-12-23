package server.retention;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import protocol.NumericSettings;
import server.db.HistoryRetentionStore;
import server.db.HistoryRetentionStore.DeletionOutcome;
import server.db.HistoryRetentionStore.DeletionResult;
import server.runtime.TaskFlowClock;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Deletes finished jobs and messages that are older than the retention time, so
 * the coordinator database stops growing.
 *
 * <p>One batch deletes at most one job and {@value #MESSAGE_BATCH_SIZE}
 * messages. The pause between batches lets the scheduler use the database while
 * a backlog is deleted.
 */
public final class HistoryCleaner implements AutoCloseable {
    public static final String RETENTION_PROPERTY = "taskflow.historyRetentionMs";
    public static final String RETENTION_ENV = "TASKFLOW_HISTORY_RETENTION_MS";
    public static final long DEFAULT_RETENTION_MILLIS = Duration.ofDays(30).toMillis();
    /** Keeps every job longer than the broker's redelivery and retry delays. */
    public static final long MIN_RETENTION_MILLIS = Duration.ofHours(1).toMillis();
    public static final long KEEP_EVERYTHING = 0L;

    static final int MESSAGE_BATCH_SIZE = 100;
    static final long CHECK_INTERVAL_MILLIS = Duration.ofMinutes(5).toMillis();
    static final long BACKLOG_PAUSE_MILLIS = 10L;

    private static final Logger LOGGER = LoggerFactory.getLogger(HistoryCleaner.class);
    private static final long SHUTDOWN_TIMEOUT_MILLIS = 2_000L;

    private final HistoryRetentionStore store;
    private final long retentionMillis;
    private final TaskFlowClock clock;
    private final ScheduledExecutorService executor;
    private final AtomicBoolean started = new AtomicBoolean();

    private long jobsDeletedInPass;
    private long messagesDeletedInPass;

    public HistoryCleaner(HistoryRetentionStore store, long retentionMillis, TaskFlowClock clock) {
        this.store = Objects.requireNonNull(store, "store");
        this.retentionMillis = requireRetention(retentionMillis);
        this.clock = Objects.requireNonNull(clock, "clock");
        this.executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "history-cleaner");
            thread.setDaemon(true);
            return thread;
        });
    }

    /** Returns {@link #KEEP_EVERYTHING} when deletion is switched off. */
    public static long retentionMillisFromRuntime() {
        return retentionMillis(System.getenv(), System.getProperties());
    }

    static long retentionMillis(Map<String, String> environment, Properties properties) {
        String value = properties.getProperty(RETENTION_PROPERTY);
        if (value == null || value.isBlank()) {
            value = environment.get(RETENTION_ENV);
        }
        if (value == null || value.isBlank()) {
            return DEFAULT_RETENTION_MILLIS;
        }
        long millis = NumericSettings.parseLong(
                RETENTION_PROPERTY + "/" + RETENTION_ENV,
                value.trim()
        );
        return millis == KEEP_EVERYTHING ? KEEP_EVERYTHING : requireRetention(millis);
    }

    private static long requireRetention(long millis) {
        if (millis < MIN_RETENTION_MILLIS) {
            throw new IllegalArgumentException(
                    RETENTION_PROPERTY + "/" + RETENTION_ENV + " must be " + KEEP_EVERYTHING
                            + " to keep everything, or at least " + MIN_RETENTION_MILLIS + "."
            );
        }
        return millis;
    }

    public void start() {
        if (started.compareAndSet(false, true)) {
            schedule(0L);
        }
    }

    private void schedule(long delayMillis) {
        try {
            executor.schedule(this::runBatchAndReschedule, delayMillis, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            if (!executor.isShutdown()) {
                throw e;
            }
        }
    }

    private void runBatchAndReschedule() {
        long nextDelayMillis = CHECK_INTERVAL_MILLIS;
        try {
            nextDelayMillis = runBatch();
        } catch (RuntimeException e) {
            LOGGER.warn("event=history_cleanup_deferred reason=unexpected_failure error={}",
                    e.getMessage(), e);
        }
        schedule(nextDelayMillis);
    }

    /** Deletes one batch and returns the delay before the next one. */
    long runBatch() {
        long cutoff = clock.nowEpochMillis() - retentionMillis;
        DeletionResult job = store.deleteOldestFinishedJob(cutoff);
        DeletionResult messages = store.deleteOldMessages(cutoff, MESSAGE_BATCH_SIZE);
        jobsDeletedInPass += job.deleted();
        messagesDeletedInPass += messages.deleted();

        boolean failed = job.outcome() == DeletionOutcome.STORAGE_FAILURE
                || messages.outcome() == DeletionOutcome.STORAGE_FAILURE;
        boolean backlog = job.deleted() > 0 || messages.deleted() == MESSAGE_BATCH_SIZE;
        if (!failed && backlog) {
            return BACKLOG_PAUSE_MILLIS;
        }

        if (failed) {
            LOGGER.warn("event=history_cleanup_deferred reason=storage_failure");
        }
        if (jobsDeletedInPass > 0 || messagesDeletedInPass > 0) {
            LOGGER.info("event=history_cleanup_completed jobs={} messages={} retention_ms={}",
                    jobsDeletedInPass, messagesDeletedInPass, retentionMillis);
        }
        jobsDeletedInPass = 0;
        messagesDeletedInPass = 0;
        return CHECK_INTERVAL_MILLIS;
    }

    @Override
    public void close() {
        executor.shutdownNow();
        boolean stopped;
        try {
            stopped = executor.awaitTermination(SHUTDOWN_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            stopped = false;
        }
        if (!stopped) {
            throw new IllegalStateException("History cleaner did not stop within the shutdown bound.");
        }
    }
}
