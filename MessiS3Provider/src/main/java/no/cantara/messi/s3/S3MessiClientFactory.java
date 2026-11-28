package no.cantara.messi.s3;

import no.cantara.config.ApplicationProperties;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClientFactory;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.avro.AvroSettings;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;

import java.io.IOException;
import java.net.URI;

/**
 * Alias {@code s3}. Required: {@code s3.bucket-name} and {@code local-temp-folder}. Optional:
 * <ul>
 * <li>{@code s3.region}: otherwise the AWS default region chain</li>
 * <li>{@code s3.key-prefix}: keys are written under it</li>
 * <li>{@code s3.credential-provider}: {@code default} (the AWS default chain, the default) or {@code static} with
 * {@code s3.access-key-id} and {@code s3.secret-access-key}</li>
 * <li>{@code s3.endpoint}: another S3 endpoint, such as a local emulator; path-style addressing is then used</li>
 * </ul>
 * and the keys of {@link AvroSettings}.
 */
public class S3MessiClientFactory implements MessiClientFactory {

    @Override
    public Class<?> providerClass() {
        return S3MessiClient.class;
    }

    @Override
    public String alias() {
        return "s3";
    }

    @Override
    public MessiClient create(ApplicationProperties configuration) {
        String bucket = required(configuration, "s3.bucket-name");
        AvroSettings settings = AvroSettings.of(configuration);
        S3AvroStore store = new S3AvroStore(s3Client(configuration), bucket, configuration.get("s3.key-prefix"));
        try {
            store.verifyAccess();
        } catch (IOException e) {
            store.close();
            throw new MessiException("No access to " + store.location(), e);
        }
        return new S3MessiClient(store, settings);
    }

    static S3Client s3Client(ApplicationProperties configuration) {
        S3ClientBuilder builder = S3Client.builder().credentialsProvider(credentials(configuration));
        String region = configuration.get("s3.region");
        if (region != null && !region.isBlank()) {
            builder.region(Region.of(region));
        }
        String endpoint = configuration.get("s3.endpoint");
        if (endpoint != null && !endpoint.isBlank()) {
            builder.endpointOverride(URI.create(endpoint)).forcePathStyle(true);
        }
        return builder.build();
    }

    private static AwsCredentialsProvider credentials(ApplicationProperties configuration) {
        String provider = configuration.get("s3.credential-provider", "default");
        if ("static".equalsIgnoreCase(provider)) {
            return StaticCredentialsProvider.create(AwsBasicCredentials.create(
                    required(configuration, "s3.access-key-id"), required(configuration, "s3.secret-access-key")));
        }
        if ("default".equalsIgnoreCase(provider)) {
            return DefaultCredentialsProvider.builder().build();
        }
        throw new IllegalArgumentException("s3.credential-provider must be 'default' or 'static': " + provider);
    }

    private static String required(ApplicationProperties configuration, String key) {
        String value = configuration.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing configuration property: " + key);
        }
        return value;
    }
}
