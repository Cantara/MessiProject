package no.cantara.messi.s3;

import no.cantara.messi.avro.AvroMessiClient;
import no.cantara.messi.avro.AvroSettings;

/**
 * Topics as Avro segments in an S3 bucket.
 */
public class S3MessiClient extends AvroMessiClient {

    static final String TECHNOLOGY = "s3";

    public S3MessiClient(S3AvroStore store, AvroSettings settings) {
        super(store, settings, TECHNOLOGY);
    }
}
