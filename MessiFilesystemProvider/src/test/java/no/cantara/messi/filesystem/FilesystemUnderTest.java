package no.cantara.messi.filesystem;

import no.cantara.config.ApplicationProperties;
import no.cantara.config.ProviderLoader;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClientFactory;
import no.cantara.messi.tck.Capability;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.EnumSet;
import java.util.Set;

final class FilesystemUnderTest {

    static final Set<Capability> CAPABILITIES = EnumSet.of(Capability.STREAMING, Capability.RETAINS, Capability.METADATA,
            Capability.LAST_MESSAGE, Capability.CURSOR_COMPARE, Capability.EXTERNAL_ID_CURSOR,
            Capability.PROVIDER_TIME_CURSOR, Capability.PROVIDER_SEQUENCE_CURSOR, Capability.SEEK);

    static MessiClient create() {
        try {
            Path root = Files.createTempDirectory(Files.createDirectories(Paths.get("target")), "fs-tck-");
            return create(root, "1", Long.toString(64 * 1024));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static MessiClient sharded(int shards) {
        try {
            Path root = Files.createTempDirectory(Files.createDirectories(Paths.get("target")), "fs-shards-");
            return create(root, "1", Long.toString(64 * 1024), shards);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static MessiClient create(Path root, String maxSeconds, String maxBytes) {
        return create(root, maxSeconds, maxBytes, 1);
    }

    private static MessiClient create(Path root, String maxSeconds, String maxBytes, int shards) {
        ApplicationProperties configuration = ApplicationProperties.builder()
                .values()
                .put("local-temp-folder", root.resolve("tmp").toString())
                .put("shard.count", Integer.toString(shards))
                .put("avro-file.max.seconds", maxSeconds)
                .put("avro-file.max.bytes", maxBytes)
                .put("avro-file.sync.interval", "4096")
                .put("poll-interval.ms", "50")
                .put("filesystem.storage-folder", root.resolve("store").toString())
                .end()
                .build();
        return ProviderLoader.configure(configuration, "filesystem", MessiClientFactory.class);
    }
}
