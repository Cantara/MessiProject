package no.cantara.messi.kinesis;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiStreamingTck;

import java.util.Set;

public class KinesisStreamingTest extends MessiStreamingTck {

    @Override
    protected MessiClient createClient() {
        return KinesisUnderTest.create();
    }

    @Override
    protected Set<Capability> capabilities() {
        return KinesisUnderTest.CAPABILITIES;
    }
}
