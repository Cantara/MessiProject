package no.cantara.messi.memory;

import no.cantara.config.ApplicationProperties;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClientFactory;
import no.cantara.messi.api.MessiULIDUtils;

/**
 * The in-memory reference provider, alias {@code memory}. Nothing survives the client.
 * <p>
 * Configuration: {@code memory.shard.count} (default 1), {@code memory.queue.visibility.timeout.ms} (default 30000),
 * {@code memory.ulid.future.tolerance.ms} (default 30000).
 */
public class MemoryMessiClientFactory implements MessiClientFactory {

    @Override
    public Class<?> providerClass() {
        return MemoryMessiClient.class;
    }

    @Override
    public String alias() {
        return "memory";
    }

    @Override
    public MessiClient create(ApplicationProperties applicationProperties) {
        return new MemoryMessiClient(
                (int) longOf(applicationProperties, "memory.shard.count", 1),
                longOf(applicationProperties, "memory.queue.visibility.timeout.ms", 30_000),
                longOf(applicationProperties, "memory.ulid.future.tolerance.ms", MessiULIDUtils.DEFAULT_FUTURE_TOLERANCE_MILLIS));
    }

    private static long longOf(ApplicationProperties applicationProperties, String key, long defaultValue) {
        String value = applicationProperties.get(key);
        return value == null || value.isBlank() ? defaultValue : Long.parseLong(value.trim());
    }
}
