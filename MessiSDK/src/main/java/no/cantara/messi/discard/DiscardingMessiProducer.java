package no.cantara.messi.discard;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiMessages;

import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

public class DiscardingMessiProducer implements MessiProducer {

    private final String topic;
    private final Consumer<DiscardingMessiProducer> closeAction;
    private volatile boolean closed;

    DiscardingMessiProducer(String topic, Consumer<DiscardingMessiProducer> closeAction) {
        this.topic = topic;
        this.closeAction = closeAction;
    }

    @Override
    public String topic() {
        return topic;
    }

    @Override
    public void publish(MessiMessage... messages) throws MessiClosedException {
        if (closed) {
            throw new MessiClosedException("The producer is closed");
        }
        MessiMessages.requireNonNull(messages);
    }

    @Override
    public CompletableFuture<Void> publishAsync(MessiMessage... messages) {
        publish(messages);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        closed = true;
        closeAction.accept(this);
    }
}
