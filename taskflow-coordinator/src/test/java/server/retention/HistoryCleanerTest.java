package server.retention;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import server.db.HistoryRetentionStore;
import server.runtime.TaskFlowClock;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Queue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HistoryCleanerTest {
    private static final long HOUR = 60L * 60L * 1_000L;
    private static final long NOW = 100L * HOUR;

    private final FakeStore store = new FakeStore();

    @Test
    void askedForEverythingOlderThanTheRetentionTime() {
        try (HistoryCleaner cleaner = cleaner(2L * HOUR)) {
            cleaner.runBatch();
        }

        assertEquals(List.of(98L * HOUR), store.jobCutoffs);
        assertEquals(List.of(98L * HOUR), store.messageCutoffs);
        assertEquals(List.of(HistoryCleaner.MESSAGE_BATCH_SIZE), store.messageLimits);
    }

    @Test
    void continuesSoonOnlyWhileABacklogRemains() {
        store.jobs.addAll(List.of(1, 0, 0));
        store.messages.addAll(List.of(3, HistoryCleaner.MESSAGE_BATCH_SIZE, 99));

        try (HistoryCleaner cleaner = cleaner(HOUR)) {
            assertEquals(HistoryCleaner.BACKLOG_PAUSE_MILLIS, cleaner.runBatch());
            assertEquals(HistoryCleaner.BACKLOG_PAUSE_MILLIS, cleaner.runBatch());
            assertEquals(HistoryCleaner.CHECK_INTERVAL_MILLIS, cleaner.runBatch());
        }
    }

    @Test
    void aStorageFailureWaitsForTheNextCheckInsteadOfRetryingAtOnce() {
        store.jobs.add(FakeStore.FAILURE);
        store.messages.add(HistoryCleaner.MESSAGE_BATCH_SIZE);

        try (HistoryCleaner cleaner = cleaner(HOUR)) {
            assertEquals(HistoryCleaner.CHECK_INTERVAL_MILLIS, cleaner.runBatch());
        }
    }

    @Test
    @Timeout(10)
    void deletesABacklogInTheBackgroundAndStopsOnClose() throws Exception {
        store.jobs.addAll(List.of(1, 1, 1));
        store.expectedCalls = new CountDownLatch(4);
        HistoryCleaner cleaner = cleaner(HOUR);

        cleaner.start();
        cleaner.start();

        assertTrue(store.expectedCalls.await(5, TimeUnit.SECONDS));
        cleaner.close();
        assertDoesNotThrow(cleaner::close);
        assertEquals(4, store.jobCutoffs.size());
    }

    @Test
    void keepsHistoryForThirtyDaysUnlessConfigured() {
        assertEquals(30L * 24L * HOUR, HistoryCleaner.retentionMillis(Map.of(), new Properties()));

        Map<String, String> environment = Map.of(HistoryCleaner.RETENTION_ENV, "7200000");
        assertEquals(2L * HOUR, HistoryCleaner.retentionMillis(environment, new Properties()));

        Properties properties = new Properties();
        properties.setProperty(HistoryCleaner.RETENTION_PROPERTY, "0");
        assertEquals(HistoryCleaner.KEEP_EVERYTHING,
                HistoryCleaner.retentionMillis(environment, properties));
    }

    @Test
    void refusesARetentionTimeThatCouldForgetAJobDuringRedelivery() {
        for (String value : List.of("-1", "1", String.valueOf(HOUR - 1L), "30 days")) {
            assertThrows(IllegalArgumentException.class, () -> HistoryCleaner.retentionMillis(
                    Map.of(HistoryCleaner.RETENTION_ENV, value), new Properties()), value);
        }
        assertThrows(IllegalArgumentException.class, () -> cleaner(HistoryCleaner.KEEP_EVERYTHING));
    }

    private HistoryCleaner cleaner(long retentionMillis) {
        return new HistoryCleaner(store, retentionMillis, new FixedClock());
    }

    private static final class FixedClock implements TaskFlowClock {
        @Override
        public Instant now() {
            return Instant.ofEpochMilli(NOW);
        }

        @Override
        public long nowEpochMillis() {
            return NOW;
        }
    }

    /** Answers each call with the next prepared count, then with nothing to delete. */
    private static final class FakeStore implements HistoryRetentionStore {
        private static final int FAILURE = -1;

        private final Queue<Integer> jobs = new ArrayDeque<>();
        private final Queue<Integer> messages = new ArrayDeque<>();
        private final List<Long> jobCutoffs = new ArrayList<>();
        private final List<Long> messageCutoffs = new ArrayList<>();
        private final List<Integer> messageLimits = new ArrayList<>();
        private CountDownLatch expectedCalls = new CountDownLatch(0);

        @Override
        public DeletionResult deleteOldestFinishedJob(long finishedBefore) {
            jobCutoffs.add(finishedBefore);
            return next(jobs);
        }

        @Override
        public DeletionResult deleteOldMessages(long olderThan, int limit) {
            messageCutoffs.add(olderThan);
            messageLimits.add(limit);
            DeletionResult result = next(messages);
            expectedCalls.countDown();
            return result;
        }

        private static DeletionResult next(Queue<Integer> prepared) {
            int deleted = prepared.isEmpty() ? 0 : prepared.remove();
            return deleted == FAILURE
                    ? DeletionResult.storageFailure()
                    : DeletionResult.committed(deleted);
        }
    }
}
