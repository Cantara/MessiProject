package no.cantara.messi.api;

import no.cantara.messi.protos.MessiMessage;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Reads one shard in order, keeping its own position. Use it from one thread at a time; {@link #close()} may be called
 * from any thread.
 */
public interface MessiStreamingConsumer extends AutoCloseable {

    /**
     * @return the name of the topic.
     */
    String topic();

    /**
     * Receive the next message, waiting at most the given time.
     *
     * @return the next message, or {@code null} if none arrived in time
     * @throws InterruptedException if the thread is interrupted while waiting
     * @throws MessiClosedException if the consumer is closed before or during the call
     */
    MessiMessage receive(int timeout, TimeUnit unit) throws InterruptedException, MessiClosedException;

    /**
     * Receive the next message without blocking. The future never completes with {@code null}: it completes when a
     * message is available, or exceptionally with {@link MessiClosedException} when the consumer is closed.
     * Cancelling it leaves the message unread. Actions attached to the future may run on the consumer's own thread;
     * they must not block on another receive of this consumer.
     */
    CompletableFuture<? extends MessiMessage> receiveAsync();

    /**
     * @return a cursor positioned just after the last message received, or at the start position if none was received.
     * Its {@link MessiCursor#checkpoint()} can be stored and resumed from.
     */
    MessiCursor currentPosition();

    /**
     * Position the consumer at the first message whose ULID time is at or after the timestamp.
     *
     * @param timestamp milliseconds since the epoch
     * @throws UnsupportedOperationException if the provider cannot seek
     */
    void seek(long timestamp);

    /**
     * @return the shard this consumer reads.
     */
    MessiShard shard();

    boolean isClosed();

    @Override
    void close();
}
