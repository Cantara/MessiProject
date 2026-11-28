package no.cantara.messi.filesystem;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiStreamingTck;

import java.util.Map;
import java.util.Set;

public class FilesystemStreamingTest extends MessiStreamingTck {

    @Override
    protected MessiClient createClient() {
        return FilesystemUnderTest.create();
    }

    @Override
    protected Set<Capability> capabilities() {
        return FilesystemUnderTest.CAPABILITIES;
    }

    @Override
    protected Map<String, String> knownDefects() {
        return Map.ofEntries(
                Map.entry("thatAReceiveRightAfterACancelledOneSeesTheSameMessage", "02: a cancelled receiveAsync takes the message with it (phase 3)"),
                Map.entry("thatAllFieldsOfAMessageSurvive", "02-D1, 02-D2: an external id with / deadlocks the producer"),
                Map.entry("thatACursorOfAnotherProviderIsRefused", "02: a foreign cursor is cast without a check"),
                Map.entry("thatAProviderSequenceCursorFindsItsMessage", "02: a sequence cursor is parsed as a ULID"),
                Map.entry("thatCheckpointsResume", "02-D7: currentPosition is not implemented"),
                Map.entry("thatThePositionBeforeTheFirstReceiveResumes", "02-D7: currentPosition is not implemented"),
                Map.entry("thatGeneratedUlidsIncreaseAcrossProducers", "02-D3: several producers corrupt the order"),
                Map.entry("thatPublishAsyncKeepsCallOrder", "02: publishAsync does not keep call order"));
    }
}
