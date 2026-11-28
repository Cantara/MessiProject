package no.cantara.messi.kinesis;

import no.cantara.config.ApplicationProperties;
import no.cantara.config.ProviderLoader;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClientFactory;
import no.cantara.messi.tck.Capability;

import java.util.EnumSet;
import java.util.Set;

final class KinesisSimulatorUnderTest {

    static final Set<Capability> CAPABILITIES = EnumSet.of(Capability.STREAMING, Capability.RETAINS,
            Capability.LAST_MESSAGE, Capability.CURSOR_COMPARE, Capability.EXTERNAL_ID_CURSOR,
            Capability.PROVIDER_TIME_CURSOR, Capability.PROVIDER_SEQUENCE_CURSOR, Capability.SEEK);

    static MessiClient create() {
        return ProviderLoader.configure(ApplicationProperties.builder()
                .testDefaults()
                .values()
                .put("poll-interval", "100")
                .end()
                .build(), "kinesis-simulator", MessiClientFactory.class);
    }
}
