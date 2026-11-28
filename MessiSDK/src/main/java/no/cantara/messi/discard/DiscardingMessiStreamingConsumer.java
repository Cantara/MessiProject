package no.cantara.messi.discard;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiCursor;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.protos.MessiMessage;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public class DiscardingMessiStreamingConsumer implements MessiStreamingConsumer {

    private final DiscardingMessiShard shard;
    private final Consumer<DiscardingMessiStreamingConsumer> closeAction;
    private final CountDownLatch closed = new CountDownLatch(1);
    private final CompletableFuture<MessiMessage> never = new CompletableFuture<>();

    DiscardingMessiStreamingConsumer(DiscardingMessiShard shard, Consumer<DiscardingMessiStreamingConsumer> closeAction) {
        this.shard = shard;
        this.closeAction = closeAction;
    }

    @Override
    public String topic() {
        return shard.topic().name();
    }

    @Override
    public MessiMessage receive(int timeout, TimeUnit unit) throws InterruptedException, MessiClosedException {
        if (closed.await(timeout, unit)) {
            throw new MessiClosedException("The consumer is closed");
        }
        return null;
    }

    @Override
    public CompletableFuture<MessiMessage> receiveAsync() {
        // a copy, so that cancelling one future does not cancel the others
        return never.thenApply(message -> message);
    }

    @Override
    public MessiCursor currentPosition() {
        return new DiscardingMessiCursor();
    }

    @Override
    public void seek(long timestamp) {
    }

    @Override
    public DiscardingMessiShard shard() {
        return shard;
    }

    @Override
    public boolean isClosed() {
        return closed.getCount() == 0;
    }

    @Override
    public void close() {
        closed.countDown();
        never.completeExceptionally(new MessiClosedException("The consumer was closed"));
        closeAction.accept(this);
    }
}
