package no.cantara.messi.kinesis;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiClientTck;

import java.util.Set;

public class KinesisClientTest extends MessiClientTck {

    @Override
    protected MessiClient createClient() {
        return KinesisUnderTest.create();
    }

    @Override
    protected Set<Capability> capabilities() {
        return KinesisUnderTest.CAPABILITIES;
    }
}
