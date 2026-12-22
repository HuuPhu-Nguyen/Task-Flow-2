package server.db;

/**
 * Deletes old history that recovery and message replay no longer need.
 *
 * <p>Each call is one small transaction. Unfinished jobs are never deleted, no
 * matter how old they are.
 */
public interface HistoryRetentionStore {
    int MAX_MESSAGE_BATCH_SIZE = 1_000;

    enum DeletionOutcome {
        COMMITTED,
        STORAGE_FAILURE
    }

    /** A storage failure deleted nothing. */
    record DeletionResult(DeletionOutcome outcome, int deleted) {
        public DeletionResult {
            outcome = outcome == null ? DeletionOutcome.STORAGE_FAILURE : outcome;
            if (deleted < 0 || (outcome == DeletionOutcome.STORAGE_FAILURE && deleted != 0)) {
                throw new IllegalArgumentException("deleted does not match the outcome.");
            }
        }

        public static DeletionResult committed(int deleted) {
            return new DeletionResult(DeletionOutcome.COMMITTED, deleted);
        }

        public static DeletionResult storageFailure() {
            return new DeletionResult(DeletionOutcome.STORAGE_FAILURE, 0);
        }
    }

    /**
     * Deletes the completed or failed job that finished first, with its tasks
     * and attempts, if it finished before the given time.
     */
    DeletionResult deleteOldestFinishedJob(long finishedBefore);

    /**
     * Deletes messages that were sent before the given time, or that were
     * created before it and could not be sent.
     */
    DeletionResult deleteOldMessages(long olderThan, int limit);

    static int requireMessageBatchLimit(int limit) {
        if (limit < 1 || limit > MAX_MESSAGE_BATCH_SIZE) {
            throw new IllegalArgumentException(
                    "Message batch limit must be between 1 and " + MAX_MESSAGE_BATCH_SIZE + "."
            );
        }
        return limit;
    }
}
