package no.cantara.messi.sqs;

import no.cantara.config.ApplicationProperties;
import no.cantara.config.ProviderLoader;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClientFactory;
import no.cantara.messi.tck.Capability;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testng.SkipException;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * LocalStack's SQS, one container for the whole test run. Without Docker the tests are skipped, except in CI.
 */
final class SQSUnderTest {

    static final Set<Capability> CAPABILITIES = EnumSet.of(Capability.QUEUING, Capability.RETAINS, Capability.REDELIVERY);

    private static String endpoint;

    static synchronized String endpoint() {
        if (endpoint == null) {
            if (System.getenv("CI") == null && !DockerClientFactory.instance().isDockerAvailable()) {
                throw new SkipException("Docker is not available");
            }
            GenericContainer<?> localstack = new GenericContainer<>("localstack/localstack:4.14.0")
                    .withEnv("SERVICES", "sqs")
                    .withExposedPorts(4566)
                    .waitingFor(Wait.forHttp("/_localstack/health").forPort(4566));
            localstack.start();
            endpoint = "http://" + localstack.getHost() + ":" + localstack.getMappedPort(4566);
        }
        return endpoint;
    }

    static MessiClient create() {
        return create(Map.of());
    }

    static MessiClient create(Map<String, String> overrides) {
        return ProviderLoader.configure(configuration(overrides), "sqs", MessiClientFactory.class);
    }

    static ApplicationProperties configuration(Map<String, String> overrides) {
        java.util.Map<String, String> values = new java.util.HashMap<>(Map.of(
                "region", "us-east-1",
                "sqs.endpoint", endpoint(),
                "credentials.keyid", "test",
                "credentials.secret", "test",
                "queue.prefix", "messi-",
                "queue.autocreate", "true",
                "queue.visibility-timeout-seconds", "3",
                "queue.long-poll-seconds", "1"));
        values.putAll(overrides);
        var builder = ApplicationProperties.builder().values();
        values.forEach(builder::put);
        return builder.end().build();
    }

    static SqsClient sqsClient() {
        return SQSMessiClientFactory.sqsClient(configuration(Map.of()));
    }
}
