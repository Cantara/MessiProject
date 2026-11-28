package no.cantara.messi.filesystem;

import no.cantara.config.ApplicationProperties;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClientFactory;
import no.cantara.messi.avro.AvroSettings;

import java.nio.file.Paths;

/**
 * Alias {@code filesystem}. Required: {@code filesystem.storage-folder} and {@code local-temp-folder}. The other keys
 * are those of {@link AvroSettings}.
 */
public class FilesystemMessiClientFactory implements MessiClientFactory {

    @Override
    public Class<?> providerClass() {
        return FilesystemMessiClient.class;
    }

    @Override
    public String alias() {
        return "filesystem";
    }

    @Override
    public MessiClient create(ApplicationProperties applicationProperties) {
        String storageFolder = applicationProperties.get("filesystem.storage-folder");
        if (storageFolder == null || storageFolder.isBlank()) {
            throw new IllegalArgumentException("Missing configuration property: filesystem.storage-folder");
        }
        return new FilesystemMessiClient(Paths.get(storageFolder), AvroSettings.of(applicationProperties));
    }
}
