package no.cantara.messi.s3;

import no.cantara.config.ApplicationProperties;
import no.cantara.config.ProviderLoader;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClientFactory;
import no.cantara.messi.tck.Capability;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testng.SkipException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.EnumSet;
import java.util.Set;

/**
 * LocalStack's S3, one container for the whole test run. Without Docker the tests are skipped, except in CI.
 */
final class S3UnderTest {

    static final Set<Capability> CAPABILITIES = EnumSet.of(Capability.STREAMING, Capability.RETAINS, Capability.METADATA,
            Capability.LAST_MESSAGE, Capability.CURSOR_COMPARE, Capability.EXTERNAL_ID_CURSOR,
            Capability.PROVIDER_TIME_CURSOR, Capability.PROVIDER_SEQUENCE_CURSOR, Capability.SEEK);

    private static final String BUCKET = "messi";

    private static String endpoint;

    static synchronized String endpoint() {
        if (endpoint == null) {
            if (System.getenv("CI") == null && !DockerClientFactory.instance().isDockerAvailable()) {
                throw new SkipException("Docker is not available");
            }
            GenericContainer<?> localstack = new GenericContainer<>("localstack/localstack:4.14.0")
                    .withEnv("SERVICES", "s3")
                    .withExposedPorts(4566)
                    .waitingFor(Wait.forHttp("/_localstack/health").forPort(4566));
            localstack.start();
            String started = "http://" + localstack.getHost() + ":" + localstack.getMappedPort(4566);
            try (S3Client s3 = s3Client(started)) {
                s3.createBucket(request -> request.bucket(BUCKET));
            }
            endpoint = started;
        }
        return endpoint;
    }

    static MessiClient create() {
        return create(BUCKET);
    }

    static MessiClient create(String bucket) {
        return create(bucket, 1);
    }

    static MessiClient sharded(int shards) {
        return create(BUCKET, shards);
    }

    private static MessiClient create(String bucket, int shards) {
        try {
            Path temp = Files.createTempDirectory(Files.createDirectories(Paths.get("target")), "tck-");
            ApplicationProperties configuration = ApplicationProperties.builder()
                    .values()
                    .put("local-temp-folder", temp.toString())
                    .put("shard.count", Integer.toString(shards))
                    .put("avro-file.max.seconds", "1")
                    .put("avro-file.max.bytes", Long.toString(64 * 1024))
                    .put("poll-interval.ms", "50")
                    .put("s3.bucket-name", bucket)
                    .put("s3.key-prefix", "tck")
                    .put("s3.region", "us-east-1")
                    .put("s3.endpoint", endpoint())
                    .put("s3.credential-provider", "static")
                    .put("s3.access-key-id", "test")
                    .put("s3.secret-access-key", "test")
                    .end()
                    .build();
            return ProviderLoader.configure(configuration, "s3", MessiClientFactory.class);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static S3Client s3Client(String endpoint) {
        return S3MessiClientFactory.s3Client(ApplicationProperties.builder()
                .values()
                .put("s3.region", Region.US_EAST_1.id())
                .put("s3.endpoint", endpoint)
                .put("s3.credential-provider", "static")
                .put("s3.access-key-id", "test")
                .put("s3.secret-access-key", "test")
                .end()
                .build());
    }

    static S3AvroStore store(String prefix) {
        return new S3AvroStore(s3Client(endpoint()), BUCKET, prefix);
    }
}
