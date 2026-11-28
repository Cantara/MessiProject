package no.cantara.messi.kinesis;

import no.cantara.config.ApplicationProperties;
import no.cantara.config.ProviderLoader;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClientFactory;
import no.cantara.messi.tck.Capability;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testng.SkipException;
import software.amazon.awssdk.services.kinesis.KinesisClient;

import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * LocalStack's Kinesis, one container for the whole test run. Without Docker the tests are skipped, except in CI.
 */
final class KinesisUnderTest {

    static final Set<Capability> CAPABILITIES = EnumSet.of(Capability.STREAMING, Capability.RETAINS,
            Capability.CURSOR_COMPARE, Capability.EXTERNAL_ID_CURSOR, Capability.PROVIDER_TIME_CURSOR,
            Capability.PROVIDER_SEQUENCE_CURSOR, Capability.SEEK);

    private static String endpoint;

    static synchronized String endpoint() {
        if (endpoint == null) {
            if (System.getenv("CI") == null && !DockerClientFactory.instance().isDockerAvailable()) {
                throw new SkipException("Docker is not available");
            }
            GenericContainer<?> localstack = new GenericContainer<>("localstack/localstack:4.14.0")
                    .withEnv("SERVICES", "kinesis")
                    .withExposedPorts(4566)
                    .waitingFor(Wait.forHttp("/_localstack/health").forPort(4566));
            localstack.start();
            endpoint = "http://" + localstack.getHost() + ":" + localstack.getMappedPort(4566);
        }
        return endpoint;
    }

    static ApplicationProperties configuration(Map<String, String> overrides) {
        Map<String, String> values = new HashMap<>(Map.of(
                "region", "us-east-1",
                "kinesis.endpoint", endpoint(),
                "credentials.keyid", "test",
                "credentials.secret", "test",
                "stream.prefix", "messi-",
                "stream.autocreate", "true",
                "poll-interval", "100"));
        values.putAll(overrides);
        var builder = ApplicationProperties.builder().values();
        values.forEach(builder::put);
        return builder.end().build();
    }

    static MessiClient create() {
        return create(Map.of());
    }

    static MessiClient create(Map<String, String> overrides) {
        return ProviderLoader.configure(configuration(overrides), "kinesis", MessiClientFactory.class);
    }

    static KinesisClient kinesisClient() {
        return KinesisMessiClientFactory.kinesisClient(configuration(Map.of()));
    }
}
