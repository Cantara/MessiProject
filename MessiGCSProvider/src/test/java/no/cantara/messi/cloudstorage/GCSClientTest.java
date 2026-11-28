package no.cantara.messi.cloudstorage;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiClientTck;

import java.util.Set;

public class GCSClientTest extends MessiClientTck {

    @Override
    protected MessiClient createClient() {
        return GCSUnderTest.create();
    }

    @Override
    protected Set<Capability> capabilities() {
        return GCSUnderTest.CAPABILITIES;
    }
}
