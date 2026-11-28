package no.cantara.messi.s3;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiShardTck;

import java.util.EnumSet;
import java.util.Set;

public class S3ShardTest extends MessiShardTck {

    @Override
    protected MessiClient createClient() {
        return S3UnderTest.sharded(4);
    }

    @Override
    protected Set<Capability> capabilities() {
        Set<Capability> capabilities = EnumSet.copyOf(S3UnderTest.CAPABILITIES);
        capabilities.add(Capability.MULTI_SHARD);
        return capabilities;
    }
}
