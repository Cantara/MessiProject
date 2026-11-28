package no.cantara.messi.api;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Receives messages whose progress the provider keeps. Every message must be acked after it is processed. A message
 * that is not acked within the provider's visibility timeout is delivered again, to this or another consumer.
 * Use it from one thread at a time; {@link #close()} may be called from any thread.
 */
public interface MessiQueuingConsumer extends AutoCloseable {

    /**
     * @return the name of the topic.
     */
    String topic();

    /**
     * Receive one message, waiting at most the given time.
     *
     * @return a handle of the message, or {@code null} if none arrived in time
     * @throws InterruptedException if the thread is interrupted while waiting
     * @throws MessiClosedException if the consumer is closed before or during the call
     */
    MessiQueuingMessageHandle receive(int timeout, TimeUnit unit) throws InterruptedException, MessiClosedException;

    /**
     * Receive one message without blocking. The future never completes with {@code null}: it completes when a message
     * is available, or exceptionally with {@link MessiClosedException} when the consumer is closed.
     */
    CompletableFuture<? extends MessiQueuingAsyncMessageHandle> receiveAsync();

    /**
     * @return the shard this consumer reads.
     */
    MessiShard shard();

    boolean isClosed();

    @Override
    void close();
}
