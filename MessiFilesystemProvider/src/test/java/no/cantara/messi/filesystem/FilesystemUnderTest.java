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
            ApplicationProperties configuration = ApplicationProperties.builder()
                    .values()
                    .put("local-temp-folder", root.resolve("tmp").toString())
                    .put("avro-file.max.seconds", "1")
                    .put("avro-file.max.bytes", Long.toString(64 * 1024))
                    .put("avro-file.sync.interval", "4096")
                    .put("listing.min-interval-seconds", "0")
                    .put("filesystem.storage-folder", root.resolve("store").toString())
                    .end()
                    .build();
            return ProviderLoader.configure(configuration, "filesystem", MessiClientFactory.class);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
