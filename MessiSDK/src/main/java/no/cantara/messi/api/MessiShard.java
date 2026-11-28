package no.cantara.messi.api;

import no.cantara.messi.protos.MessiMessage;

/**
 * One shard of a topic: an ordered sequence of messages. A shard supports streaming consumers, queuing consumers,
 * or both. Thread-safe.
 */
public interface MessiShard extends AutoCloseable {

    /**
     * @return the id of this shard.
     */
    String id();

    /**
     * A queuing consumer has its progress kept by the provider. Every message must be acked after it is processed;
     * a message that is not acked in time is delivered again, possibly out of order. Delivery is at least once.
     *
     * @return whether {@link #queuingConsumer()} is supported.
     */
    default boolean supportsQueuing() {
        return false;
    }

    /**
     * @return a new queuing consumer.
     * @throws UnsupportedOperationException if the provider has no queuing consumers
     * @throws MessiClosedException          if the shard is closed
     */
    default MessiQueuingConsumer queuingConsumer() {
        throw new UnsupportedOperationException("The provider does not support queuing consumers");
    }

    /**
     * A streaming consumer keeps its own position and reads the shard in order. The application stores checkpoints
     * to resume after a restart. Delivery is at least once.
     *
     * @return whether {@link #streamingConsumer(MessiCursor)} is supported.
     */
    default boolean supportsStreaming() {
        return false;
    }

    /**
     * @param initialPosition where to start reading, from {@link #cursorOf()} or one of the cursor methods
     * @return a new streaming consumer
     * @throws UnsupportedOperationException     if the provider has no streaming consumers, or does not support the
     *                                           kind of cursor
     * @throws MessiNotCompatibleCursorException if the cursor is from another provider or shard
     * @throws MessiNoSuchExternalIdException    if an external id cursor finds no message
     * @throws MessiClosedException              if the shard is closed
     */
    default MessiStreamingConsumer streamingConsumer(MessiCursor initialPosition) {
        throw new UnsupportedOperationException("The provider does not support streaming consumers");
    }

    /**
     * @return a builder of cursors for this shard.
     */
    MessiCursor.Builder cursorOf();

    /**
     * @param checkpoint a string returned by {@link MessiCursor#checkpoint()} of a cursor of this shard, by this or
     *                   an earlier version of the provider
     * @return the cursor
     * @throws IllegalArgumentException if the checkpoint is not valid
     */
    MessiCursor cursorOfCheckpoint(String checkpoint);

    /**
     * @return a cursor positioned just before the message: reading from it returns the message first.
     */
    MessiCursor cursorAt(MessiMessage message);

    /**
     * @return a cursor positioned just after the message: reading from it returns the message that follows it.
     */
    MessiCursor cursorAfter(MessiMessage message);

    /**
     * @return the last message of the shard at the time of the call, or {@code null} if the shard is empty.
     * @throws UnsupportedOperationException if the provider cannot read it without scanning the shard
     */
    default MessiMessage lastMessage() throws MessiClosedException {
        throw new UnsupportedOperationException("The provider cannot read the last message");
    }

    /**
     * @return {@link #cursorAt(MessiMessage)} of the last message at the time of the call, or {@code null} if the
     * shard is empty.
     * @throws UnsupportedOperationException if the provider cannot find the last message without scanning the shard
     */
    MessiCursor cursorAtLastMessage() throws MessiClosedException;

    /**
     * @return a cursor positioned after the last message at the time of the call; for an empty shard, a cursor at its
     * beginning.
     * @throws UnsupportedOperationException if the provider cannot find the last message without scanning the shard
     */
    MessiCursor cursorAfterLastMessage() throws MessiClosedException;

    /**
     * @return a cursor for "whatever is published after the cursor is used". Unlike
     * {@link #cursorAfterLastMessage()}, the position is decided when a consumer is created from it.
     */
    MessiCursor cursorHead();

    /**
     * @return a cursor at the oldest retained message.
     */
    MessiCursor cursorAtTrimHorizon();

    /**
     * @return the topic that this shard belongs to.
     */
    MessiTopic topic();

    boolean isClosed();

    /**
     * Close the consumers created through this shard.
     */
    @Override
    void close();
}
