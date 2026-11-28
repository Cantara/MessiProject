package no.cantara.messi.sqs;

import no.cantara.config.ApplicationProperties;
import no.cantara.config.ProviderLoader;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClientFactory;
import no.cantara.messi.tck.Capability;

import java.util.EnumSet;
import java.util.Set;

final class SqsSimulatorUnderTest {

    static final Set<Capability> CAPABILITIES = EnumSet.of(Capability.QUEUING, Capability.RETAINS);

    static MessiClient create() {
        return ProviderLoader.configure(ApplicationProperties.builder().testDefaults().build(), "sqs-simulator", MessiClientFactory.class);
    }
}
