package no.cantara.messi.sqs;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiQueuingTck;

import java.util.Set;

public class SQSQueuingTest extends MessiQueuingTck {

    @Override
    protected MessiClient createClient() {
        return SQSUnderTest.create();
    }

    @Override
    protected Set<Capability> capabilities() {
        return SQSUnderTest.CAPABILITIES;
    }
}
