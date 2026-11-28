package no.cantara.messi.kinesis;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiShardTck;

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

public class KinesisShardTest extends MessiShardTck {

    @Override
    protected MessiClient createClient() {
        return KinesisUnderTest.create(Map.of("stream.shardcount", "4"));
    }

    @Override
    protected Set<Capability> capabilities() {
        Set<Capability> capabilities = EnumSet.copyOf(KinesisUnderTest.CAPABILITIES);
        capabilities.add(Capability.MULTI_SHARD);
        return capabilities;
    }

    @Override
    protected boolean routesWithMessiShardRouter() {
        return false; // Kinesis hashes partition keys itself
    }
}
