package no.cantara.messi.kinesis;

import no.cantara.config.ApplicationProperties;
import no.cantara.messi.api.MessiClientFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.KinesisClientBuilder;

import java.net.URI;
import java.time.Duration;

/**
 * Alias {@code kinesis}. Every key is optional:
 * <ul>
 * <li>{@code region}: otherwise the AWS default region chain</li>
 * <li>{@code credentials.keyid} and {@code credentials.secret}: otherwise the AWS default credentials chain</li>
 * <li>{@code kinesis.endpoint}: another endpoint, such as a local emulator</li>
 * </ul>
 * and the keys of {@link KinesisMessiSettings}.
 */
public class KinesisMessiClientFactory implements MessiClientFactory {

    @Override
    public Class<?> providerClass() {
        return KinesisMessiClient.class;
    }

    @Override
    public String alias() {
        return "kinesis";
    }

    @Override
    public KinesisMessiClient create(ApplicationProperties configuration) {
        KinesisMessiSettings settings = KinesisMessiSettings.of(configuration);
        return new KinesisMessiClient(kinesisClient(configuration), settings);
    }

    static KinesisClient kinesisClient(ApplicationProperties configuration) {
        KinesisClientBuilder builder = KinesisClient.builder()
                .overrideConfiguration(config -> config.apiCallTimeout(Duration.ofSeconds(60)))
                .credentialsProvider(credentials(configuration));
        String region = configuration.get("region");
        if (region != null && !region.isBlank()) {
            builder.region(Region.of(region));
        }
        String endpoint = configuration.get("kinesis.endpoint");
        if (endpoint != null && !endpoint.isBlank()) {
            builder.endpointOverride(URI.create(endpoint));
        }
        return builder.build();
    }

    private static AwsCredentialsProvider credentials(ApplicationProperties configuration) {
        String keyId = blankToNull(configuration.get("credentials.keyid"));
        String secret = blankToNull(configuration.get("credentials.secret"));
        if (keyId == null && secret == null) {
            return DefaultCredentialsProvider.builder().build();
        }
        if (keyId == null || secret == null) {
            throw new IllegalArgumentException("Set both credentials.keyid and credentials.secret, or neither");
        }
        return StaticCredentialsProvider.create(AwsBasicCredentials.create(keyId, secret));
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value;
    }
}
