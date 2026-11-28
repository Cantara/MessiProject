package no.cantara.messi.filesystem;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiShardTck;

import java.util.EnumSet;
import java.util.Set;

public class FilesystemShardTest extends MessiShardTck {

    @Override
    protected MessiClient createClient() {
        return FilesystemUnderTest.sharded(4);
    }

    @Override
    protected Set<Capability> capabilities() {
        Set<Capability> capabilities = EnumSet.copyOf(FilesystemUnderTest.CAPABILITIES);
        capabilities.add(Capability.MULTI_SHARD);
        return capabilities;
    }
}
