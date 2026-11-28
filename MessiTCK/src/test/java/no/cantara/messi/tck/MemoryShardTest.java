package no.cantara.messi.tck;

import no.cantara.messi.api.MessiClient;

import java.util.EnumSet;
import java.util.Set;

public class MemoryShardTest extends MessiShardTck {

    @Override
    protected MessiClient createClient() {
        return MemoryProviderUnderTest.create(4);
    }

    @Override
    protected Set<Capability> capabilities() {
        Set<Capability> capabilities = EnumSet.copyOf(MemoryProviderUnderTest.CAPABILITIES);
        capabilities.add(Capability.MULTI_SHARD);
        return capabilities;
    }
}
