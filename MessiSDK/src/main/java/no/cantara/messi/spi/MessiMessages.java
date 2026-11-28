package no.cantara.messi.spi;

import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.protos.MessiProvider;

import java.util.Objects;

/**
 * Helpers for providers.
 */
public final class MessiMessages {

    private MessiMessages() {
    }

    /**
     * The message as a provider stores it: with its ULID, a {@code provider} block of this write, and a
     * {@code firstProvider} block that is set on the first write and kept afterwards.
     *
     * @param sequenceNumber the provider's sequence number, or null if it is not known before the write
     */
    public static MessiMessage stored(MessiMessage message, ULID.Value ulid, String technology, String shardId,
                                      String sequenceNumber, long publishedTimestamp) {
        MessiProvider.Builder provider = MessiProvider.newBuilder()
                .setTechnology(technology)
                .setPublishedTimestamp(publishedTimestamp);
        if (shardId != null) {
            provider.setShardId(shardId);
        }
        if (sequenceNumber != null) {
            provider.setSequenceNumber(sequenceNumber);
        }
        MessiProvider current = provider.build();
        MessiMessage.Builder builder = message.toBuilder()
                .setUlid(MessiULIDUtils.toMessiUlid(ulid))
                .setProvider(current);
        if (!message.hasFirstProvider()) {
            builder.setFirstProvider(current);
        }
        return builder.build();
    }

    /**
     * @throws NullPointerException if the array or a message of it is null
     */
    public static void requireNonNull(MessiMessage[] messages) {
        Objects.requireNonNull(messages, "messages");
        for (MessiMessage message : messages) {
            Objects.requireNonNull(message, "one of the messages is null");
        }
    }
}
