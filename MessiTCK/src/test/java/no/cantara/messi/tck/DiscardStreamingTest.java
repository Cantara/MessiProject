package no.cantara.messi.tck;

import no.cantara.config.ApplicationProperties;
import no.cantara.config.ProviderLoader;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClientFactory;

import java.util.EnumSet;
import java.util.Set;

public class DiscardStreamingTest extends MessiStreamingTck {

    @Override
    protected MessiClient createClient() {
        return ProviderLoader.configure(ApplicationProperties.builder().build(), "discard", MessiClientFactory.class);
    }

    @Override
    protected Set<Capability> capabilities() {
        // keeps nothing: there is never a last message, and lastMessage() says so with null
        return EnumSet.of(Capability.STREAMING, Capability.QUEUING, Capability.LAST_MESSAGE);
    }
}
