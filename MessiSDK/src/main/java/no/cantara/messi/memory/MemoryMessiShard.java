package no.cantara.messi.memory;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiCursor;
import no.cantara.messi.api.MessiNotCompatibleCursorException;
import no.cantara.messi.api.MessiShard;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class MemoryMessiShard implements MessiShard {

    private final MemoryMessiTopic topic;
    private final MemoryShardData data;
    private final long visibilityTimeoutMillis;
    private final Set<AutoCloseable> consumers = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    MemoryMessiShard(MemoryMessiTopic topic, MemoryShardData data, long visibilityTimeoutMillis) {
        this.topic = topic;
        this.data = data;
        this.visibilityTimeoutMillis = visibilityTimeoutMillis;
    }

    @Override
    public String id() {
        return data.id;
    }

    @Override
    public boolean supportsQueuing() {
        return true;
    }

    @Override
    public synchronized MemoryMessiQueuingConsumer queuingConsumer() {
        requireOpen();
        MemoryMessiQueuingConsumer consumer = new MemoryMessiQueuingConsumer(this, data, visibilityTimeoutMillis, consumers::remove);
        consumers.add(consumer);
        return consumer;
    }

    @Override
    public boolean supportsStreaming() {
        return true;
    }

    @Override
    public synchronized MemoryMessiStreamingConsumer streamingConsumer(MessiCursor initialPosition) {
        requireOpen();
        if (!(initialPosition instanceof MemoryMessiCursor)) {
            throw new MessiNotCompatibleCursorException("Not a cursor of the memory provider: " + initialPosition);
        }
        MemoryMessiCursor cursor = (MemoryMessiCursor) initialPosition;
        if (cursor.shardId != null && !cursor.shardId.equals(data.id)) {
            throw new MessiNotCompatibleCursorException(String.format("The cursor belongs to shard %s, not %s", cursor.shardId, data.id));
        }
        MemoryMessiStreamingConsumer consumer = new MemoryMessiStreamingConsumer(this, data, cursor, consumers::remove);
        consumers.add(consumer);
        return consumer;
    }

    @Override
    public MemoryMessiCursor.Builder cursorOf() {
        return new MemoryMessiCursor.Builder().shardId(data.id);
    }

    @Override
    public MemoryMessiCursor cursorOfCheckpoint(String checkpoint) {
        return cursorOf().checkpoint(checkpoint).build();
    }

    @Override
    public MemoryMessiCursor cursorAt(MessiMessage message) {
        return cursorOf().ulid(MessiULIDUtils.toUlid(message.getUlid())).inclusive(true).build();
    }

    @Override
    public MemoryMessiCursor cursorAfter(MessiMessage message) {
        return cursorOf().ulid(MessiULIDUtils.toUlid(message.getUlid())).inclusive(false).build();
    }

    @Override
    public MessiMessage lastMessage() {
        requireOpen();
        data.lock.lock();
        try {
            return data.log.isEmpty() ? null : data.log.get(data.log.size() - 1);
        } finally {
            data.lock.unlock();
        }
    }

    @Override
    public MemoryMessiCursor cursorAtLastMessage() {
        MessiMessage last = lastMessage();
        return last == null ? null : cursorAt(last);
    }

    @Override
    public MemoryMessiCursor cursorAfterLastMessage() {
        MessiMessage last = lastMessage();
        return last == null ? cursorOf().ulid(MessiULIDUtils.beginningOfTime()).inclusive(true).build() : cursorAfter(last);
    }

    @Override
    public MemoryMessiCursor cursorHead() {
        return cursorOf().now().build();
    }

    @Override
    public MemoryMessiCursor cursorAtTrimHorizon() {
        return cursorOf().oldest().inclusive(true).build();
    }

    @Override
    public MemoryMessiTopic topic() {
        return topic;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        for (AutoCloseable consumer : consumers.toArray(new AutoCloseable[0])) {
            if (consumer instanceof MemoryMessiStreamingConsumer) {
                ((MemoryMessiStreamingConsumer) consumer).close();
            } else {
                ((MemoryMessiQueuingConsumer) consumer).close();
            }
        }
        consumers.clear();
    }

    private void requireOpen() {
        if (closed) {
            throw new MessiClosedException("Shard " + data.id + " is closed");
        }
    }
}
