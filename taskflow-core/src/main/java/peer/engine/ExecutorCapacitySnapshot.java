package peer.engine;

import java.util.List;
import java.util.Map;

public record ExecutorCapacitySnapshot(
        String executorInstanceId,
        long sequence,
        int totalCapacityUnits,
        int availableCapacityUnits,
        Map<String, Integer> maxConcurrencyByTaskType,
        List<String> activeAssignmentIds
) {
    public ExecutorCapacitySnapshot {
        maxConcurrencyByTaskType = maxConcurrencyByTaskType == null
                ? Map.of()
                : Map.copyOf(maxConcurrencyByTaskType);
        activeAssignmentIds = activeAssignmentIds == null
                ? List.of()
                : List.copyOf(activeAssignmentIds);
    }
}
