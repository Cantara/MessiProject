package no.cantara.messi.s3;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.tck.Capability;
import no.cantara.messi.tck.MessiStreamingTck;

import java.util.Set;

public class S3StreamingTest extends MessiStreamingTck {

    @Override
    protected MessiClient createClient() {
        return S3UnderTest.create();
    }

    @Override
    protected Set<Capability> capabilities() {
        return S3UnderTest.CAPABILITIES;
    }
}
