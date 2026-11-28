package no.cantara.messi.filesystem;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiClientTck;

import java.util.Set;

public class FilesystemClientTest extends MessiClientTck {

    @Override
    protected MessiClient createClient() {
        return FilesystemUnderTest.create();
    }

    @Override
    protected Set<Capability> capabilities() {
        return FilesystemUnderTest.CAPABILITIES;
    }
}
