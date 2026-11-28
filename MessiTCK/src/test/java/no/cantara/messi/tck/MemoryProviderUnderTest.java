package no.cantara.messi.tck;

import no.cantara.config.ApplicationProperties;
import no.cantara.config.ProviderLoader;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClientFactory;

import java.util.EnumSet;
import java.util.Set;

final class MemoryProviderUnderTest {

    static final Set<Capability> CAPABILITIES = EnumSet.complementOf(EnumSet.of(Capability.MULTI_SHARD));

    private MemoryProviderUnderTest() {
    }

    static MessiClient create(int shards) {
        ApplicationProperties applicationProperties = ApplicationProperties.builder()
                .values()
                .put("memory.shard.count", Integer.toString(shards))
                .put("memory.queue.visibility.timeout.ms", "2000")
                .end()
                .build();
        return ProviderLoader.configure(applicationProperties, "memory", MessiClientFactory.class);
    }
}
