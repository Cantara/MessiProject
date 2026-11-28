package no.cantara.messi.discard;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiQueuingAsyncMessageHandle;
import no.cantara.messi.api.MessiQueuingConsumer;
import no.cantara.messi.api.MessiQueuingMessageHandle;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public class DiscardingMessiQueuingConsumer implements MessiQueuingConsumer {

    private final DiscardingMessiShard shard;
    private final Consumer<DiscardingMessiQueuingConsumer> closeAction;
    private final CountDownLatch closed = new CountDownLatch(1);
    private final CompletableFuture<MessiQueuingAsyncMessageHandle> never = new CompletableFuture<>();

    DiscardingMessiQueuingConsumer(DiscardingMessiShard shard, Consumer<DiscardingMessiQueuingConsumer> closeAction) {
        this.shard = shard;
        this.closeAction = closeAction;
    }

    @Override
    public String topic() {
        return shard.topic().name();
    }

    @Override
    public MessiQueuingMessageHandle receive(int timeout, TimeUnit unit) throws InterruptedException, MessiClosedException {
        if (closed.await(timeout, unit)) {
            throw new MessiClosedException("The consumer is closed");
        }
        return null;
    }

    @Override
    public CompletableFuture<MessiQueuingAsyncMessageHandle> receiveAsync() {
        return never.thenApply(handle -> handle);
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
