package no.cantara.messi.kinesis;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiClientTck;

import java.util.Map;
import java.util.Set;

public class KinesisSimulatorClientTest extends MessiClientTck {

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
                Map.entry("thatCloseFailsAPendingStreamingReceiveAsync", "06-D11: close races the pending receive (phase 6)"),
                Map.entry("thatAProducerRefusesAUlidFarInTheFuture", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatNullMessagesAreRefused", "06: a message without a partition key is refused (phase 6)"),
                Map.entry("thatATopicCanBeUsedAgainAfterItsHandleIsClosed", "06-D11: lifecycle"),
                Map.entry("thatAnUnknownShardIsRefused", "06-D10: shard ids are not checked"),
                Map.entry("thatCloseWakesAStreamingReceive", "06-D11: close does not stop a receive"),
                Map.entry("thatClosingTheClientClosesEverything", "06-D11: lifecycle"));
    }
}
