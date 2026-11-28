package no.cantara.messi.avro;

import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiMessages;
import no.cantara.messi.spi.MessiSerialExecutor;

import java.util.concurrent.CompletableFuture;

/**
 * A producer of the Avro engine. When {@code publish} returns, the messages are in a file on local disk and survive a
 * crash of the process; they are in the store, and readable, once the window is uploaded. {@code close} uploads them
 * and throws if it cannot.
 */
public class AvroMessiProducer implements MessiProducer {

    private final AvroMessiTopic topic;
    private final AvroShardWriter writer;
    private final MessiSerialExecutor async;
    private volatile boolean closed;

    AvroMessiProducer(AvroMessiTopic topic, AvroShardWriter writer) {
        this.topic = topic;
        this.writer = writer;
        this.async = new MessiSerialExecutor("messi-avro-producer-" + topic.name());
    }

    @Override
    public String topic() {
        return topic.name();
    }

    @Override
    public void publish(MessiMessage... messages) throws MessiClosedException {
        requireOpen();
        try {
            async.awaitSubmitted();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MessiException("Interrupted while waiting for publishAsync", e);
        }
        write(messages);
    }

    private void write(MessiMessage[] messages) {
        MessiMessages.requireNonNull(messages);
        if (messages.length > 0) {
            writer.publish(messages);
        }
    }

    @Override
    public synchronized CompletableFuture<Void> publishAsync(MessiMessage... messages) {
        requireOpen();
        MessiMessages.requireNonNull(messages);
        MessiMessage[] copy = messages.clone();
        return async.submit(stop -> {
            write(copy);
            return null;
        }, null);
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
        }
        try {
            async.drainAndClose();
            topic.client().releaseWriter(writer);
        } finally {
            topic.closed(this);
        }
    }

    private void requireOpen() {
        if (closed) {
            throw new MessiClosedException("The producer is closed");
        }
    }
}
