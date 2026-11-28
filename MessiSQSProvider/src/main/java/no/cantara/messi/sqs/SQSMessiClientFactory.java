package no.cantara.messi.sqs;

import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import no.cantara.config.ApplicationProperties;
import no.cantara.messi.api.MessiClientFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.SqsClientBuilder;

import java.net.URI;
import java.time.Duration;

/**
 * Alias {@code sqs}. Every key is optional:
 * <ul>
 * <li>{@code region}: otherwise the AWS default region chain</li>
 * <li>{@code credentials.keyid} and {@code credentials.secret}: otherwise the AWS default credentials chain</li>
 * <li>{@code sqs.endpoint}: another endpoint, such as a local emulator</li>
 * <li>{@code max.connections}: connections to SQS, 500 by default; each consumer that waits holds one</li>
 * </ul>
 * and the keys of {@link SQSMessiSettings}.
 */
public class SQSMessiClientFactory implements MessiClientFactory {

    @Override
    public Class<?> providerClass() {
        return SQSMessiClient.class;
    }

    @Override
    public String alias() {
        return "sqs";
    }

    @Override
    public SQSMessiClient create(ApplicationProperties configuration) {
        SQSMessiSettings settings = SQSMessiSettings.of(configuration);
        return new SQSMessiClient(sqsClient(configuration), settings);
    }

    static SqsClient sqsClient(ApplicationProperties configuration) {
        String connections = blankToNull(configuration.get("max.connections"));
        SqsClientBuilder builder = SqsClient.builder()
                .httpClientBuilder(Apache5HttpClient.builder()
                        .maxConnections(connections == null ? 500 : Integer.parseInt(connections.trim())))
                // longer than the longest long poll, which is 20 seconds
                .overrideConfiguration(config -> config.apiCallAttemptTimeout(Duration.ofSeconds(30)))
                .credentialsProvider(credentials(configuration));
        String region = configuration.get("region");
        if (region != null && !region.isBlank()) {
            builder.region(Region.of(region));
        }
        String endpoint = configuration.get("sqs.endpoint");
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
