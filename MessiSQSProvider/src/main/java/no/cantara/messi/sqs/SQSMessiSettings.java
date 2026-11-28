package no.cantara.messi.sqs;

import no.cantara.config.ApplicationProperties;
import no.cantara.messi.api.MessiULIDUtils;

/**
 * @param queuePrefix              {@code queue.prefix}: the queue of a topic is the prefix followed by the topic name
 * @param autocreate               {@code queue.autocreate}: create a queue that is missing
 * @param visibilityTimeoutSeconds {@code queue.visibility-timeout-seconds}, of a queue that is created
 * @param maxReceiveCount          {@code queue.max-receive-count}: after this many deliveries without an ack a message
 *                                 of a created queue moves to its dead-letter queue; 0 creates no dead-letter queue
 * @param deadLetterSuffix         {@code queue.dead-letter.suffix}
 * @param longPollSeconds          {@code queue.long-poll-seconds}: the longest one receive request waits, 1 to 20
 * @param publishAttempts          {@code publish.attempts}
 * @param publishBackoffMillis     {@code publish.backoff.ms}: the first pause between attempts, doubled each time
 * @param futureToleranceMillis    {@code ulid.future.tolerance.ms}
 * @param fifo                     {@code queue.fifo}: topics are FIFO queues, whose names end in {@code .fifo}
 * @param batchSameGroup           {@code publish.order}, of FIFO queues: {@code strict} (false) never sends two messages
 *                                 of a message group in a request, so that a retry cannot reorder them;
 *                                 {@code batched} (true) is faster and may reorder when SQS refuses part of a request
 */
public record SQSMessiSettings(String queuePrefix,
                               boolean autocreate,
                               int visibilityTimeoutSeconds,
                               int maxReceiveCount,
                               String deadLetterSuffix,
                               int longPollSeconds,
                               int publishAttempts,
                               long publishBackoffMillis,
                               long futureToleranceMillis,
                               boolean fifo,
                               boolean batchSameGroup) {

    public SQSMessiSettings {
        require(visibilityTimeoutSeconds >= 0 && visibilityTimeoutSeconds <= 43_200, "queue.visibility-timeout-seconds must be 0 to 43200");
        require(maxReceiveCount >= 0 && maxReceiveCount <= 1_000, "queue.max-receive-count must be 0 to 1000");
        require(maxReceiveCount == 0 || !deadLetterSuffix.isEmpty(), "queue.dead-letter.suffix must not be empty");
        require(longPollSeconds >= 1 && longPollSeconds <= 20, "queue.long-poll-seconds must be 1 to 20");
        require(publishAttempts >= 1, "publish.attempts must be at least 1");
        require(publishBackoffMillis >= 0, "publish.backoff.ms must not be negative");
    }

    public static SQSMessiSettings of(ApplicationProperties configuration) {
        String order = configuration.get("publish.order", "strict");
        require(order.equalsIgnoreCase("strict") || order.equalsIgnoreCase("batched"),
                "publish.order must be 'strict' or 'batched': " + order);
        return new SQSMessiSettings(
                configuration.get("queue.prefix", ""),
                Boolean.parseBoolean(configuration.get("queue.autocreate", "false")),
                Math.toIntExact(number(configuration, "queue.visibility-timeout-seconds", 30)),
                Math.toIntExact(number(configuration, "queue.max-receive-count", 5)),
                configuration.get("queue.dead-letter.suffix", "-dlq"),
                Math.toIntExact(number(configuration, "queue.long-poll-seconds", 4)),
                Math.toIntExact(number(configuration, "publish.attempts", 5)),
                number(configuration, "publish.backoff.ms", 100),
                number(configuration, "ulid.future.tolerance.ms", MessiULIDUtils.DEFAULT_FUTURE_TOLERANCE_MILLIS),
                Boolean.parseBoolean(configuration.get("queue.fifo", "false")),
                order.equalsIgnoreCase("batched"));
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
