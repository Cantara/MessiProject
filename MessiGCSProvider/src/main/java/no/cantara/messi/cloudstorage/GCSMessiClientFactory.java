package no.cantara.messi.cloudstorage;

import com.google.auth.oauth2.ComputeEngineCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.storage.StorageOptions;
import no.cantara.config.ApplicationProperties;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClientFactory;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.avro.AvroSettings;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;

/**
 * Alias {@code gcs}. Required: {@code gcs.bucket-name} and {@code local-temp-folder}. Optional:
 * <ul>
 * <li>{@code gcs.key-prefix}: keys are written under it</li>
 * <li>{@code gcs.credential-provider}: {@code default} (Application Default Credentials, the default),
 * {@code service-account} with {@code gcs.service-account.key-file}, {@code compute-engine}, or {@code none} (an
 * emulator)</li>
 * <li>{@code gcs.endpoint}: another endpoint, such as a local emulator</li>
 * <li>{@code gcs.project-id}</li>
 * </ul>
 * and the keys of {@link AvroSettings}.
 */
public class GCSMessiClientFactory implements MessiClientFactory {

    private static final String SCOPE = "https://www.googleapis.com/auth/devstorage.read_write";

    @Override
    public Class<?> providerClass() {
        return GCSMessiClient.class;
    }

    @Override
    public String alias() {
        return "gcs";
    }

    @Override
    public MessiClient create(ApplicationProperties configuration) {
        String bucket = required(configuration, "gcs.bucket-name");
        AvroSettings settings = AvroSettings.of(configuration);
        StorageOptions.Builder options = StorageOptions.newBuilder();
        String endpoint = configuration.get("gcs.endpoint");
        if (endpoint != null && !endpoint.isBlank()) {
            options.setHost(endpoint);
        }
        String project = configuration.get("gcs.project-id");
        if (project != null && !project.isBlank()) {
            options.setProjectId(project);
        }
        String provider = configuration.get("gcs.credential-provider", "default");
        switch (provider.toLowerCase()) {
            case "default" -> {
            }
            case "service-account" -> options.setCredentials(serviceAccount(required(configuration, "gcs.service-account.key-file")));
            case "compute-engine" -> options.setCredentials(ComputeEngineCredentials.create());
            case "none" -> options.setCredentials(NoCredentials.getInstance());
            default -> throw new IllegalArgumentException(
                    "gcs.credential-provider must be 'default', 'service-account', 'compute-engine' or 'none': " + provider);
        }
        GCSAvroStore store = new GCSAvroStore(options.build().getService(), bucket, configuration.get("gcs.key-prefix"));
        try {
            store.verifyAccess();
        } catch (IOException e) {
            store.close();
            throw new MessiException("No access to " + store.location(), e);
        }
        return new GCSMessiClient(store, settings);
    }

    private static GoogleCredentials serviceAccount(String keyFile) {
        try (InputStream in = Files.newInputStream(Paths.get(keyFile))) {
            return ServiceAccountCredentials.fromStream(in).createScoped(List.of(SCOPE));
        } catch (IOException e) {
            throw new IllegalArgumentException("Cannot read gcs.service-account.key-file: " + keyFile, e);
        }
    }

    private static String required(ApplicationProperties configuration, String key) {
        String value = configuration.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing configuration property: " + key);
        }
        return value;
    }
}
