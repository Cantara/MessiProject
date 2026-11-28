package no.cantara.messi.memory;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiQueuingAsyncMessageHandle;
import no.cantara.messi.api.MessiQueuingConsumer;
import no.cantara.messi.api.MessiQueuingMessageHandle;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiSerialExecutor;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public class MemoryMessiQueuingConsumer implements MessiQueuingConsumer {

    private final MemoryMessiShard shard;
    private final MemoryShardData data;
    private final long visibilityTimeoutNanos;
    private final Consumer<AutoCloseable> closeAction;
    private final MessiSerialExecutor async;
    private volatile boolean closed;

    MemoryMessiQueuingConsumer(MemoryMessiShard shard, MemoryShardData data, long visibilityTimeoutMillis, Consumer<AutoCloseable> closeAction) {
        this.shard = shard;
        this.data = data;
        this.visibilityTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(visibilityTimeoutMillis);
        this.closeAction = closeAction;
        this.async = new MessiSerialExecutor("messi-memory-queue-" + shard.topic().name() + "-" + data.id);
    }

    @Override
    public String topic() {
        return shard.topic().name();
    }

    @Override
    public MessiQueuingMessageHandle receive(int timeout, TimeUnit unit) throws InterruptedException, MessiClosedException {
        async.settle(); // a cancelled receive has put its message back
        Integer index = take(unit.toNanos(timeout));
        return index == null ? null : new Handle(index);
    }

    /**
     * @return the log index of a message that is now in flight, or null on timeout
     */
    private Integer take(long remaining) throws InterruptedException {
        data.lock.lockInterruptibly();
        try {
            while (true) {
                if (closed) {
                    throw new MessiClosedException("The consumer is closed");
                }
                long now = System.nanoTime();
                long nextDue = Long.MAX_VALUE;
                Integer due = null;
                for (Map.Entry<Integer, Long> entry : data.inFlight.entrySet()) {
                    long wait = entry.getValue() - now;
                    if (wait <= 0) {
                        due = entry.getKey();
                        break;
                    }
                    nextDue = Math.min(nextDue, wait);
                }
                if (due == null && data.queueNext < data.log.size()) {
                    due = data.queueNext++;
                }
                if (due != null) {
                    data.inFlight.put(due, now + visibilityTimeoutNanos);
                    return due;
                }
                if (remaining <= 0) {
                    return null;
                }
                long slice = Math.min(remaining, nextDue);
                long left = data.changed.awaitNanos(slice);
                remaining -= slice - Math.max(left, 0);
            }
        } finally {
            data.lock.unlock();
        }
    }

    @Override
    public CompletableFuture<? extends MessiQueuingAsyncMessageHandle> receiveAsync() {
        return async.submit(stop -> {
            while (!stop.getAsBoolean()) {
                Integer index = take(TimeUnit.MILLISECONDS.toNanos(100));
                if (index != null) {
                    return new AsyncHandle(index);
                }
            }
            return null;
        }, unread -> returnToQueue(unread.index));
    }

    private void returnToQueue(int index) {
        data.lock.lock();
        try {
            data.inFlight.replace(index, System.nanoTime());
            data.changed.signalAll();
        } finally {
            data.lock.unlock();
        }
    }

    private MessiMessage messageAt(int index) {
        data.lock.lock();
        try {
            return data.log.get(index);
        } finally {
            data.lock.unlock();
        }
    }

    private void acknowledge(int index) {
        data.lock.lock();
        try {
            data.inFlight.remove(index);
        } finally {
            data.lock.unlock();
        }
    }

    @Override
    public MemoryMessiShard shard() {
        return shard;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        closed = true;
        data.wakeAll();
        async.cancelAndClose();
        closeAction.accept(this);
    }

    private final class Handle implements MessiQueuingMessageHandle {
        private final int index;
        private final MessiMessage message;

        private Handle(int index) {
            this.index = index;
            this.message = messageAt(index);
        }

        @Override
        public MessiMessage message() {
            return message;
        }

        @Override
        public void ack() {
            acknowledge(index);
        }
    }

    private final class AsyncHandle implements MessiQueuingAsyncMessageHandle {
        private final int index;
        private final MessiMessage message;

        private AsyncHandle(int index) {
            this.index = index;
            this.message = messageAt(index);
        }

        @Override
        public MessiMessage message() {
            return message;
        }

        @Override
        public CompletableFuture<Void> ack() {
            acknowledge(index);
            return CompletableFuture.completedFuture(null);
        }
    }
}
