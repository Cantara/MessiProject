package no.cantara.messi.kinesis;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiStreamingTck;

import java.util.Map;
import java.util.Set;

public class KinesisSimulatorStreamingTest extends MessiStreamingTck {

    @Override
    protected MessiClient createClient() {
        return KinesisSimulatorUnderTest.create();
    }

    @Override
    protected Set<Capability> capabilities() {
        return KinesisSimulatorUnderTest.CAPABILITIES;
    }

    @Override
    protected Map<String, String> knownDefects() {
        return Map.ofEntries(
                Map.entry("thatACancelledReceiveAsyncLosesNothing", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatAReceiveRightAfterACancelledOneSeesTheSameMessage", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatAGeneratedUlidFollowsAGivenOne", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatAMessageWithoutFirstProviderGetsOne", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatAProviderSequenceCursorFindsItsMessage", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatAProviderTimeCursorMovesByTime", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatAWaitingConsumerReceivesWhatIsPublished", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatAnExternalIdCursorFindsItsMessage", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatCheckpointsResume", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatConcurrentPublishingLosesNothing", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatCursorsAtAndAfterAMessageWork", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatCursorsCanBeCompared", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatEveryConsumerReadsTheWholeStream", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatGeneratedUlidsIncreaseAcrossProducers", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatManyMessagesAndLargeOnesArriveInOrder", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatPublishAsyncKeepsCallOrder", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatReceiveAsyncDeliversInOrder", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatSeekMovesByTime", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatTopicsAreIsolated", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatACursorOfAnotherProviderIsRefused", "06-D9: a foreign cursor is not refused as such"),
                Map.entry("thatTheLastMessageIsFound", "06: lastMessage is not implemented"),
                Map.entry("thatThePositionBeforeTheFirstReceiveResumes", "06-D8: currentPosition is not implemented"));
    }
}
