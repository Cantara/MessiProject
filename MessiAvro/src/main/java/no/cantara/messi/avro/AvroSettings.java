package no.cantara.messi.avro;

import no.cantara.config.ApplicationProperties;
import no.cantara.messi.api.MessiULIDUtils;
import org.apache.avro.file.CodecFactory;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Objects;

/**
 * The settings of the engine, shared by the providers built on it.
 *
 * @param localTempFolder       where windows are buffered before upload; it belongs to one store
 * @param maxSeconds            a window is sealed and uploaded when it is this old
 * @param maxBytes              a window is sealed and uploaded when its file is this large
 * @param syncInterval          the window file is forced to disk every this many bytes
 * @param maxPendingUploads     publishing waits while this many sealed windows wait for upload
 * @param closeTimeoutSeconds   how long closing waits for uploads
 * @param pollIntervalMillis    how often a waiting consumer looks for a new segment
 * @param futureToleranceMillis how far ahead of the clock a caller's ULID may be
 * @param uploadAttempts        how often an upload is tried before the writer fails
 * @param codec                 the Avro codec of new segments: {@code null}, {@code deflate}, or another codec Avro
 *                              knows and whose library is present
 * @param shardCount            the number of shards of a topic that this client creates; a topic keeps the number it
 *                              was created with
 */
public record AvroSettings(Path localTempFolder,
                           long maxSeconds,
                           long maxBytes,
                           int syncInterval,
                           int maxPendingUploads,
                           long closeTimeoutSeconds,
                           long pollIntervalMillis,
                           long futureToleranceMillis,
                           int uploadAttempts,
                           String codec,
                           int shardCount) {

    static final int MAX_SHARDS = 1024;

    public AvroSettings {
        Objects.requireNonNull(localTempFolder, "local-temp-folder");
        atLeast("avro-file.max.seconds", maxSeconds, 1);
        atLeast("avro-file.max.bytes", maxBytes, 1);
        atLeast("avro-file.sync.interval", syncInterval, 32);
        atLeast("avro-file.max.pending-uploads", maxPendingUploads, 1);
        atLeast("avro-file.close-timeout-seconds", closeTimeoutSeconds, 0);
        atLeast("poll-interval.ms", pollIntervalMillis, 1);
        atLeast("ulid.future.tolerance.ms", futureToleranceMillis, 0);
        atLeast("avro-file.upload.attempts", uploadAttempts, 1);
        atLeast("shard.count", shardCount, 1);
        if (shardCount > MAX_SHARDS) {
            throw new IllegalArgumentException("shard.count must be at most " + MAX_SHARDS + ": " + shardCount);
        }
        codec = codec == null || codec.isBlank() ? "null" : codec.trim();
        try {
            CodecFactory.fromString(codec); // refuse an unknown codec at start, not at the first publish
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Unknown avro-file.codec: " + codec, e);
        }
    }

    public static AvroSettings of(ApplicationProperties properties) {
        String folder = properties.get("local-temp-folder");
        if (folder == null || folder.isBlank()) {
            throw new IllegalArgumentException("Missing configuration property: local-temp-folder");
        }
        return new AvroSettings(Paths.get(folder),
                longOf(properties, "avro-file.max.seconds", 60),
                longOf(properties, "avro-file.max.bytes", 64L * 1024 * 1024),
                Math.toIntExact(longOf(properties, "avro-file.sync.interval", 512L * 1024)),
                Math.toIntExact(longOf(properties, "avro-file.max.pending-uploads", 4)),
                longOf(properties, "avro-file.close-timeout-seconds", 30),
                longOf(properties, "poll-interval.ms", 1000),
                longOf(properties, "ulid.future.tolerance.ms", MessiULIDUtils.DEFAULT_FUTURE_TOLERANCE_MILLIS),
                Math.toIntExact(longOf(properties, "avro-file.upload.attempts", 3)),
                properties.get("avro-file.codec"),
                Math.toIntExact(longOf(properties, "shard.count", 1)));
    }

    private static long longOf(ApplicationProperties properties, String key, long defaultValue) {
        String value = properties.get(key);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Configuration property " + key + " is not a number: " + value, e);
        }
    }

    private static void atLeast(String name, long value, long minimum) {
        if (value < minimum) {
            throw new IllegalArgumentException(name + " must be at least " + minimum + ": " + value);
        }
    }
}
