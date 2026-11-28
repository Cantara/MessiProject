package no.cantara.messi.filesystem;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiClientTck;

import java.util.Map;
import java.util.Set;

public class FilesystemClientTest extends MessiClientTck {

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
                Map.entry("thatAProducerRefusesAUlidFarInTheFuture", "01-D6: caller ULIDs are not checked (phase 3)"),
                Map.entry("thatATopicCanBeUsedAgainAfterItsHandleIsClosed", "the 2.x engine predates the 1.0 close contract (phase 3)"),
                Map.entry("thatAnUnknownShardIsRefused", "the 2.x engine predates the 1.0 close contract (phase 3)"),
                Map.entry("thatCloseFailsAPendingStreamingReceiveAsync", "the 2.x engine predates the 1.0 close contract (phase 3)"),
                Map.entry("thatCloseWakesAStreamingReceive", "the 2.x engine predates the 1.0 close contract (phase 3)"),
                Map.entry("thatClosingTheClientClosesEverything", "the 2.x engine predates the 1.0 close contract (phase 3)"));
    }
}
