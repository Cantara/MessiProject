package no.cantara.messi.cloudstorage;

import no.cantara.messi.avro.AvroMessiClient;
import no.cantara.messi.avro.AvroSettings;

/**
 * Topics as Avro segments in a Cloud Storage bucket.
 */
public class GCSMessiClient extends AvroMessiClient {

    static final String TECHNOLOGY = "gcs";

    public GCSMessiClient(GCSAvroStore store, AvroSettings settings) {
        super(store, settings, TECHNOLOGY);
    }
}
