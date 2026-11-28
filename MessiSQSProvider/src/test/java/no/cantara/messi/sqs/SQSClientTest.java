package no.cantara.messi.sqs;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiClientTck;

import java.util.Set;

public class SQSClientTest extends MessiClientTck {

    @Override
    protected MessiClient createClient() {
        return SQSUnderTest.create();
    }

    @Override
    protected Set<Capability> capabilities() {
        return SQSUnderTest.CAPABILITIES;
    }
}
