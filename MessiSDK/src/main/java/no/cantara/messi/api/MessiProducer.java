package no.cantara.messi.api;

import no.cantara.messi.protos.MessiMessage;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Publishes messages to one topic. Thread-safe.
 * <p>
 * The messages of one call are stored in the order given, and calls that follow each other are stored in that order.
 * Each message goes to the shard of its partition key; see {@code docs/contract.md}.
 * <p>
 * A message without a ULID gets one that is greater than every ULID this client has written to the shard. A ULID set
 * by the caller is kept, whatever its order, but one far ahead of the clock is refused. Messages are not
 * de-duplicated: publishing the same message twice stores it twice.
 */
public interface MessiProducer extends AutoCloseable {

    /**
     * @return the topic this producer publishes to.
     */
    String topic();

    /**
     * @see #publish(MessiMessage...)
     */
    default void publish(List<MessiMessage> messages) throws MessiClosedException {
        publish(messages.toArray(new MessiMessage[0]));
    }

    /**
     * Publish messages. When the call returns, the provider has accepted all of them; what that means for durability
     * is documented per provider.
     *
     * @param messages the messages, none of them null
     * @throws MessiClosedException         if the producer was closed before or during the call
     * @throws MessiPartialPublishException if some messages were stored and others were not
     * @throws IllegalArgumentException     if a ULID set by the caller is too far in the future
     * @throws MessiException               if the messages could not be published
     */
    void publish(MessiMessage... messages) throws MessiClosedException;

    /**
     * @see #publishAsync(MessiMessage...)
     */
    default CompletableFuture<Void> publishAsync(List<MessiMessage> messages) {
        return publishAsync(messages.toArray(new MessiMessage[0]));
    }

    /**
     * Publish messages without blocking. Calls are published in the order they were made. The future completes
     * exceptionally with what {@link #publish(MessiMessage...)} would have thrown.
     */
    CompletableFuture<Void> publishAsync(MessiMessage... messages);

    boolean isClosed();

    /**
     * Wait for publishes already accepted by {@link #publishAsync(MessiMessage...)}, then close. Idempotent.
     */
    @Override
    void close();
}
