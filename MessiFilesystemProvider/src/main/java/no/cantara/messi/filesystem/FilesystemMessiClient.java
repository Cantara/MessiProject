package no.cantara.messi.filesystem;

import no.cantara.messi.avro.AvroMessiClient;
import no.cantara.messi.avro.AvroSettings;

import java.nio.file.Path;

/**
 * Topics as Avro segments in a local folder.
 */
public class FilesystemMessiClient extends AvroMessiClient {

    static final String TECHNOLOGY = "filesystem";

    public FilesystemMessiClient(Path storageFolder, AvroSettings settings) {
        super(new FilesystemAvroStore(storageFolder), settings, TECHNOLOGY);
    }
}
