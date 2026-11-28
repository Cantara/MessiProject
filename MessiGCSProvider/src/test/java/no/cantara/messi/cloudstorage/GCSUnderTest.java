package no.cantara.messi.cloudstorage;

import no.cantara.config.ApplicationProperties;
import no.cantara.config.ProviderLoader;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClientFactory;
import no.cantara.messi.tck.Capability;
import com.google.cloud.NoCredentials;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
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
 * fake-gcs-server, one container for the whole test run. Without Docker the tests are skipped, except in CI.
 */
final class GCSUnderTest {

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
            GenericContainer<?> server = new GenericContainer<>("fsouza/fake-gcs-server:1.52.2")
                    .withCommand("-scheme", "http", "-port", "4443", "-backend", "memory")
                    .withExposedPorts(4443)
                    .waitingFor(Wait.forHttp("/storage/v1/b").forPort(4443));
            server.start();
            String started = "http://" + server.getHost() + ":" + server.getMappedPort(4443);
            try (Storage storage = storage(started)) {
                storage.create(BucketInfo.of(BUCKET));
            } catch (Exception e) {
                throw new IllegalStateException(e);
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
                    .put("gcs.bucket-name", bucket)
                    .put("gcs.key-prefix", "tck")
                    .put("gcs.project-id", "test")
                    .put("gcs.endpoint", endpoint())
                    .put("gcs.credential-provider", "none")
                    .end()
                    .build();
            return ProviderLoader.configure(configuration, "gcs", MessiClientFactory.class);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Storage storage(String endpoint) {
        return StorageOptions.newBuilder()
                .setHost(endpoint)
                .setProjectId("test")
                .setCredentials(NoCredentials.getInstance())
                .build()
                .getService();
    }

    static GCSAvroStore store(String prefix) {
        return new GCSAvroStore(storage(endpoint()), BUCKET, prefix);
    }
}
