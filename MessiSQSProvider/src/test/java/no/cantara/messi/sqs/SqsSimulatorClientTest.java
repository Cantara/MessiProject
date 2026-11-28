package no.cantara.messi.sqs;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiClientTck;

import java.util.Map;
import java.util.Set;

public class SqsSimulatorClientTest extends MessiClientTck {

    @Override
    protected MessiClient createClient() {
        return SqsSimulatorUnderTest.create();
    }

    @Override
    protected Set<Capability> capabilities() {
        return SqsSimulatorUnderTest.CAPABILITIES;
    }

    @Override
    protected Map<String, String> knownDefects() {
        return Map.ofEntries(
                Map.entry("thatAProducerRefusesAUlidFarInTheFuture", "01-D6: caller ULIDs are not checked (phase 5)"),
                Map.entry("thatATopicCanBeUsedAgainAfterItsHandleIsClosed", "05-L7: topic handles are kept after close"),
                Map.entry("thatAnInterruptedQueuingReceiveThrows", "05-L5: interrupts are not honoured"),
                Map.entry("thatCloseWakesAQueuingReceive", "05-M6, 05-L6: close does not stop a receive"),
                Map.entry("thatClosingTheClientClosesEverything", "05-L6: lifecycle"));
    }
}
