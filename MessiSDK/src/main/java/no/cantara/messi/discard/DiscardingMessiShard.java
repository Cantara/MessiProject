package no.cantara.messi.discard;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiCursor;
import no.cantara.messi.api.MessiShard;
import no.cantara.messi.protos.MessiMessage;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

public class DiscardingMessiShard implements MessiShard {

    private final DiscardingMessiTopic topic;
    private final String id;
    private final Consumer<DiscardingMessiShard> closeAction;
    private final Set<AutoCloseable> consumers = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    DiscardingMessiShard(DiscardingMessiTopic topic, String id, Consumer<DiscardingMessiShard> closeAction) {
        this.topic = topic;
        this.id = id;
        this.closeAction = closeAction;
    }

    @Override
    public String id() {
        return id;
    }

    @Override
    public boolean supportsQueuing() {
        return true;
    }

    @Override
    public synchronized DiscardingMessiQueuingConsumer queuingConsumer() {
        requireOpen();
        DiscardingMessiQueuingConsumer consumer = new DiscardingMessiQueuingConsumer(this, consumers::remove);
        consumers.add(consumer);
        return consumer;
    }

    @Override
    public boolean supportsStreaming() {
        return true;
    }

    @Override
    public synchronized DiscardingMessiStreamingConsumer streamingConsumer(MessiCursor initialPosition) {
        requireOpen();
        DiscardingMessiStreamingConsumer consumer = new DiscardingMessiStreamingConsumer(this, consumers::remove);
        consumers.add(consumer);
        return consumer;
    }

    @Override
    public MessiCursor.Builder cursorOf() {
        return new DiscardingMessiCursor.Builder();
    }

    @Override
    public MessiCursor cursorOfCheckpoint(String checkpoint) {
        return cursorOf().checkpoint(checkpoint).build();
    }

    @Override
    public MessiCursor cursorAt(MessiMessage message) {
        return new DiscardingMessiCursor();
    }

    @Override
    public MessiCursor cursorAfter(MessiMessage message) {
        return new DiscardingMessiCursor();
    }

    @Override
    public MessiMessage lastMessage() {
        return null;
    }

    @Override
    public MessiCursor cursorAtLastMessage() {
        return null;
    }

    @Override
    public MessiCursor cursorAfterLastMessage() {
        return new DiscardingMessiCursor();
    }

    @Override
    public MessiCursor cursorHead() {
        return new DiscardingMessiCursor();
    }

    @Override
    public MessiCursor cursorAtTrimHorizon() {
        return new DiscardingMessiCursor();
    }

    @Override
    public DiscardingMessiTopic topic() {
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
            if (consumer instanceof DiscardingMessiStreamingConsumer) {
                ((DiscardingMessiStreamingConsumer) consumer).close();
            } else {
                ((DiscardingMessiQueuingConsumer) consumer).close();
            }
        }
        consumers.clear();
        closeAction.accept(this);
    }

    private void requireOpen() {
        if (closed) {
            throw new MessiClosedException("The shard is closed");
        }
    }
}
