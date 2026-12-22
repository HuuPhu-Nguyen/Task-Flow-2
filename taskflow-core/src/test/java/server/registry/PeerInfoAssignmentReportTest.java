package server.registry;

import org.junit.jupiter.api.Test;
import protocol.PongMessage;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PeerInfoAssignmentReportTest {
    private static final String INSTANCE_ID = "550e8400-e29b-41d4-a716-446655440004";
    private static final String OTHER_INSTANCE_ID = "550e8400-e29b-41d4-a716-446655440005";
    private static final String FINISHED = assignmentId(1L);
    private static final String RUNNING = assignmentId(2L);

    @Test
    void remembersTheNewestReportOfAnAssignmentAlsoAfterItLeavesTheList() {
        PeerInfo peer = new PeerInfo("peer-1");
        peer.applyCapacityHeartbeat(report(INSTANCE_ID, 1L, List.of(FINISHED, RUNNING)), 1_000L);
        peer.applyCapacityHeartbeat(report(INSTANCE_ID, 2L, List.of(RUNNING)), 2_000L);

        assertEquals(1_000L, peer.assignmentReportedAtMillis(FINISHED));
        assertEquals(2_000L, peer.assignmentReportedAtMillis(RUNNING));
        assertEquals(0L, peer.assignmentReportedAtMillis(assignmentId(3L)));
    }

    @Test
    void heartbeatThatIsNotAcceptedReportsNothing() {
        PeerInfo peer = new PeerInfo("peer-1");
        peer.applyCapacityHeartbeat(report(INSTANCE_ID, 5L, List.of(RUNNING)), 1_000L);

        assertEquals(
                PeerInfo.CapacitySnapshotOutcome.STALE,
                peer.applyCapacityHeartbeat(report(INSTANCE_ID, 5L, List.of(RUNNING)), 2_000L)
        );
        assertEquals(
                PeerInfo.CapacitySnapshotOutcome.INSTANCE_CONFLICT,
                peer.applyCapacityHeartbeat(report(OTHER_INSTANCE_ID, 6L, List.of(RUNNING)), 3_000L)
        );
        assertEquals(
                PeerInfo.CapacitySnapshotOutcome.INCOMPATIBLE,
                peer.applyCapacityHeartbeat(
                        new PongMessage("peer-1", "2026-07-26T00:00:00Z", List.of("TEST")),
                        4_000L
                )
        );

        assertEquals(1_000L, peer.assignmentReportedAtMillis(RUNNING));
    }

    @Test
    void forgetsTheOldestReportsBeyondTwoFullLists() {
        PeerInfo peer = new PeerInfo("peer-1");
        int listSize = PongMessage.MAX_ACTIVE_ASSIGNMENT_IDS;
        for (int list = 0; list < 3; list++) {
            peer.applyCapacityHeartbeat(
                    report(INSTANCE_ID, list + 1L, assignmentIds(list * listSize, listSize)),
                    (list + 1L) * 1_000L
            );
        }

        assertEquals(0L, peer.assignmentReportedAtMillis(assignmentId(0L)));
        assertEquals(0L, peer.assignmentReportedAtMillis(assignmentId(listSize - 1L)));
        assertEquals(2_000L, peer.assignmentReportedAtMillis(assignmentId(listSize)));
        assertEquals(3_000L, peer.assignmentReportedAtMillis(assignmentId(3L * listSize - 1L)));
    }

    private static PongMessage report(String instanceId, long sequence, List<String> assignmentIds) {
        return new PongMessage(
                "peer-1",
                "2026-07-26T00:00:00Z",
                List.of("TEST"),
                instanceId,
                sequence,
                4,
                0,
                Map.of("TEST", 4),
                assignmentIds
        );
    }

    private static List<String> assignmentIds(long first, int count) {
        return LongStream.range(first, first + count)
                .mapToObj(PeerInfoAssignmentReportTest::assignmentId)
                .toList();
    }

    private static String assignmentId(long number) {
        return new UUID(1L, number).toString();
    }
}
