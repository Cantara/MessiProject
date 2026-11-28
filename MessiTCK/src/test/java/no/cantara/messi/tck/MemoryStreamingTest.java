package no.cantara.messi.tck;

import no.cantara.messi.api.MessiClient;

import java.util.Set;

public class MemoryStreamingTest extends MessiStreamingTck {

    @Override
    protected MessiClient createClient() {
        return MemoryProviderUnderTest.create(1);
    }

    @Override
    protected Set<Capability> capabilities() {
        return MemoryProviderUnderTest.CAPABILITIES;
    }
}
