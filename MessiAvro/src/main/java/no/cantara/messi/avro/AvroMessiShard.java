package no.cantara.messi.avro;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiCursor;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiNotCompatibleCursorException;
import no.cantara.messi.api.MessiShard;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * A handle on a shard of the Avro engine.
 */
public class AvroMessiShard implements MessiShard {

    private final AvroMessiTopic topic;
    private final String id;
    private final Set<AvroMessiStreamingConsumer> consumers = new HashSet<>(); // guarded by this
    private volatile boolean closed;

    AvroMessiShard(AvroMessiTopic topic, String id) {
        this.topic = topic;
        this.id = id;
    }

    @Override
    public String id() {
        return id;
    }

    @Override
    public boolean supportsStreaming() {
        return true;
    }

    @Override
    public AvroMessiStreamingConsumer streamingConsumer(MessiCursor initialPosition) {
        requireOpen();
        if (!(initialPosition instanceof AvroMessiCursor)) {
            throw new MessiNotCompatibleCursorException("Not a cursor of the Avro engine: " + initialPosition);
        }
        AvroMessiCursor cursor = (AvroMessiCursor) initialPosition;
        if (cursor.shardId != null && !cursor.shardId.equals(id)) {
            throw new MessiNotCompatibleCursorException(String.format("The cursor belongs to shard %s, not %s", cursor.shardId, id));
        }
        AvroMessiStreamingConsumer consumer = new AvroMessiStreamingConsumer(this, topic.client().logOf(topic.name(), id), cursor);
        synchronized (this) {
            if (!closed) {
                consumers.add(consumer);
                return consumer;
            }
        }
        consumer.close();
        throw new MessiClosedException("Shard " + id + " is closed");
    }

    synchronized void closed(AvroMessiStreamingConsumer consumer) {
        consumers.remove(consumer);
    }

    @Override
    public AvroMessiCursor.Builder cursorOf() {
        return new AvroMessiCursor.Builder().shardId(id);
    }

    @Override
    public AvroMessiCursor cursorOfCheckpoint(String checkpoint) {
        return cursorOf().checkpoint(checkpoint).build();
    }

    @Override
    public AvroMessiCursor cursorAt(MessiMessage message) {
        return cursorOf(message).inclusive(true).build();
    }

    @Override
    public AvroMessiCursor cursorAfter(MessiMessage message) {
        return cursorOf(message).inclusive(false).build();
    }

    private AvroMessiCursor.Builder cursorOf(MessiMessage message) {
        if (!message.hasUlid()) {
            throw new IllegalArgumentException("The message has no ulid");
        }
        AvroMessiCursor.Builder builder = cursorOf();
        // the sequence number tells which of two messages with the same ULID is meant
        if (message.hasProvider() && message.getProvider().getSequenceNumber().matches("[0-9]{1,18}")) {
            builder.providerSequenceNumber(message.getProvider().getSequenceNumber());
        }
        return builder.ulid(MessiULIDUtils.toUlid(message.getUlid()));
    }

    @Override
    public MessiMessage lastMessage() throws MessiClosedException {
        requireOpen();
        try {
            return topic.client().logOf(topic.name(), id).lastMessage();
        } catch (IOException e) {
            throw new MessiException("Reading the last message of topic " + topic.name() + " failed", e);
        }
    }

    @Override
    public AvroMessiCursor cursorAtLastMessage() throws MessiClosedException {
        MessiMessage last = lastMessage();
        return last == null ? null : cursorAt(last);
    }

    @Override
    public AvroMessiCursor cursorAfterLastMessage() throws MessiClosedException {
        MessiMessage last = lastMessage();
        return last == null ? cursorAtTrimHorizon() : cursorAfter(last);
    }

    @Override
    public AvroMessiCursor cursorHead() {
        return cursorOf().now().build();
    }

    @Override
    public AvroMessiCursor cursorAtTrimHorizon() {
        return cursorOf().oldest().inclusive(true).build();
    }

    @Override
    public AvroMessiTopic topic() {
        return topic;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        List<AvroMessiStreamingConsumer> open;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            open = new ArrayList<>(consumers);
        }
        open.forEach(AvroMessiStreamingConsumer::close);
    }

    private void requireOpen() {
        topic.client().requireOpen();
        if (closed) {
            throw new MessiClosedException("Shard " + id + " is closed");
        }
    }
}
