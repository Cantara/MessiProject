package no.cantara.messi.sqs;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiQueuingTck;

import java.util.Map;
import java.util.Set;

/**
 * The queuing TCK on FIFO queues.
 */
public class SQSFifoQueuingTest extends MessiQueuingTck {

    @Override
    protected MessiClient createClient() {
        return SQSUnderTest.create(Map.of("queue.fifo", "true"));
    }

    @Override
    protected Set<Capability> capabilities() {
        return SQSUnderTest.CAPABILITIES;
    }
}
