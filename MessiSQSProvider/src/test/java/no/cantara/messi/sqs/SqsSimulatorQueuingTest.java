package no.cantara.messi.sqs;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiQueuingTck;

import java.util.Set;

public class SqsSimulatorQueuingTest extends MessiQueuingTck {

    @Override
    protected MessiClient createClient() {
        return SqsSimulatorUnderTest.create();
    }

    @Override
    protected Set<Capability> capabilities() {
        return SqsSimulatorUnderTest.CAPABILITIES;
    }
}
