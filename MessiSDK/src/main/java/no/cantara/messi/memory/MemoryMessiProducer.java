package no.cantara.messi.memory;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiMessages;
import no.cantara.messi.spi.MessiSerialExecutor;
import no.cantara.messi.spi.MessiShardRouter;

import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

public class MemoryMessiProducer implements MessiProducer {

    private final MemoryMessiTopic topic;
    private final Consumer<MemoryMessiProducer> closeAction;
    private final MessiSerialExecutor async;
    private volatile boolean closed;

    MemoryMessiProducer(MemoryMessiTopic topic, Consumer<MemoryMessiProducer> closeAction) {
        this.topic = topic;
        this.closeAction = closeAction;
        this.async = new MessiSerialExecutor("messi-memory-producer-" + topic.name());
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

    private synchronized void write(MessiMessage[] messages) {
        MessiMessages.requireNonNull(messages);
        // refuse the whole call before anything of it is stored
        for (MessiMessage message : messages) {
            shardOf(message).ulids.validate(message);
        }
        for (MessiMessage message : messages) {
            shardOf(message).append(message);
        }
    }

    private MemoryShardData shardOf(MessiMessage message) {
        return topic.data.shards.get(MessiShardRouter.shardIndexOf(
                message.hasPartitionKey() ? message.getPartitionKey() : null, topic.data.shards.size()));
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
        async.drainAndClose();
        closeAction.accept(this);
    }

    private void requireOpen() {
        if (closed) {
            throw new MessiClosedException("The producer is closed");
        }
    }
}
