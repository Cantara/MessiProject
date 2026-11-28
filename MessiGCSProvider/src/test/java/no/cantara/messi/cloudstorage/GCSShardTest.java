package no.cantara.messi.cloudstorage;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiShardTck;

import java.util.EnumSet;
import java.util.Set;

public class GCSShardTest extends MessiShardTck {

    @Override
    protected MessiClient createClient() {
        return GCSUnderTest.sharded(4);
    }

    @Override
    protected Set<Capability> capabilities() {
        Set<Capability> capabilities = EnumSet.copyOf(GCSUnderTest.CAPABILITIES);
        capabilities.add(Capability.MULTI_SHARD);
        return capabilities;
    }
}
