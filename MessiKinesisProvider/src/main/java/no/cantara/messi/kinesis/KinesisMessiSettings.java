package no.cantara.messi.kinesis;

import no.cantara.config.ApplicationProperties;
import no.cantara.messi.api.MessiULIDUtils;

/**
 * @param streamPrefix          {@code stream.prefix}: the stream of a topic is the prefix followed by the topic name
 * @param autocreate            {@code stream.autocreate}: create a stream that is missing
 * @param shardCount            {@code stream.shardcount}: Messi shards, and Kinesis shards, of a stream that is created
 * @param pollIntervalMillis    {@code poll-interval}: how long a consumer that has read everything waits before it
 *                              asks again
 * @param batchSameKey          {@code publish.order}: {@code strict} (false) never sends two messages of one partition
 *                              key in a request, so that a retry cannot reorder them; {@code batched} (true) is faster
 *                              for few keys and may reorder when Kinesis refuses part of a request
 * @param publishAttempts       {@code publish.attempts}
 * @param publishBackoffMillis  {@code publish.backoff.ms}: the first pause between attempts, doubled each time
 * @param futureToleranceMillis {@code ulid.future.tolerance.ms}
 */
public record KinesisMessiSettings(String streamPrefix,
                                   boolean autocreate,
                                   int shardCount,
                                   long pollIntervalMillis,
                                   boolean batchSameKey,
                                   int publishAttempts,
                                   long publishBackoffMillis,
                                   long futureToleranceMillis) {

    public KinesisMessiSettings {
        require(shardCount >= 1 && shardCount <= 1024, "stream.shardcount must be 1 to 1024");
        require(pollIntervalMillis >= 1, "poll-interval must be at least 1");
        require(publishAttempts >= 1, "publish.attempts must be at least 1");
        require(publishBackoffMillis >= 0, "publish.backoff.ms must not be negative");
    }

    public static KinesisMessiSettings of(ApplicationProperties configuration) {
        String order = configuration.get("publish.order", "strict");
        require(order.equalsIgnoreCase("strict") || order.equalsIgnoreCase("batched"),
                "publish.order must be 'strict' or 'batched': " + order);
        return new KinesisMessiSettings(
                configuration.get("stream.prefix", ""),
                Boolean.parseBoolean(configuration.get("stream.autocreate", "false")),
                Math.toIntExact(number(configuration, "stream.shardcount", 1)),
                number(configuration, "poll-interval", 1000),
                order.equalsIgnoreCase("batched"),
                Math.toIntExact(number(configuration, "publish.attempts", 10)),
                number(configuration, "publish.backoff.ms", 100),
                number(configuration, "ulid.future.tolerance.ms", MessiULIDUtils.DEFAULT_FUTURE_TOLERANCE_MILLIS));
    }

    private static long number(ApplicationProperties configuration, String key, long defaultValue) {
        String value = configuration.get(key);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Configuration property " + key + " is not a number: " + value, e);
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }
}
