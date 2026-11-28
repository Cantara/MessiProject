package no.cantara.messi.cloudstorage;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiStreamingTck;

import java.util.Set;

public class GCSStreamingTest extends MessiStreamingTck {

    @Override
    protected MessiClient createClient() {
        return GCSUnderTest.create();
    }

    @Override
    protected Set<Capability> capabilities() {
        return GCSUnderTest.CAPABILITIES;
    }
}
