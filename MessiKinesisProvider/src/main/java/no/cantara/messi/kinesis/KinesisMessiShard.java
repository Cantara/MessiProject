package no.cantara.messi.kinesis;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiCursor;
import no.cantara.messi.api.MessiNotCompatibleCursorException;
import no.cantara.messi.api.MessiShard;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.protos.MessiProvider;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A fixed part of the hash key space of the stream of a topic, see {@link KinesisSlice}. Kinesis cannot say what its
 * last record is, so there is no last message.
 */
public class KinesisMessiShard implements MessiShard {

    private final KinesisMessiTopic topic;
    private final String id;
    private final KinesisSlice slice;
    private final Set<KinesisMessiStreamingConsumer> consumers = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    KinesisMessiShard(KinesisMessiTopic topic, KinesisSlice slice) {
        this.topic = topic;
        this.slice = slice;
        this.id = Integer.toString(slice.index());
    }

    @Override
    public String id() {
        return id;
    }

    KinesisSlice slice() {
        return slice;
    }

    @Override
    public boolean supportsStreaming() {
        return true;
    }

    @Override
    public synchronized MessiStreamingConsumer streamingConsumer(MessiCursor cursor) {
        if (closed) {
            throw new MessiClosedException("The shard handle is closed");
        }
        if (!(cursor instanceof KinesisMessiCursor kinesisCursor)) {
            throw new MessiNotCompatibleCursorException("Not a cursor of the Kinesis provider: " + cursor);
        }
        if (kinesisCursor.shardId != null && !kinesisCursor.shardId.equals(id)) {
            throw new MessiNotCompatibleCursorException(
                    "A cursor of shard " + kinesisCursor.shardId + " cannot be used on shard " + id);
        }
        KinesisMessiStreamingConsumer consumer = new KinesisMessiStreamingConsumer(this, topic.stream(), kinesisCursor,
                consumers::remove);
        consumers.add(consumer);
        return consumer;
    }

    @Override
    public MessiCursor.Builder cursorOf() {
        return new KinesisMessiCursor.Builder().shardId(id);
    }

    @Override
    public KinesisMessiCursor cursorOfCheckpoint(String checkpoint) {
        return new KinesisMessiCursor.Builder().checkpoint(checkpoint).build();
    }

    private KinesisMessiCursor cursorOfMessage(MessiMessage message, boolean inclusive) {
        Objects.requireNonNull(message);
        MessiProvider provider = message.getProvider();
        if (!KinesisReader.TECHNOLOGY.equals(provider.getTechnology()) || !provider.hasShardId() || !provider.hasSequenceNumber()) {
            throw new IllegalArgumentException("The message was not received from Kinesis");
        }
        KinesisSequenceNumber at = KinesisSequenceNumber.parse(provider.getSequenceNumber());
        if (at.kinesisShardId() == null) {
            throw new IllegalArgumentException("Not a sequence number of a message from Kinesis: " + at);
        }
        // a message of another shard of Messi makes a cursor of that shard, refused when it is used here
        return KinesisMessiCursor.ofMessage(provider.getShardId(), at.kinesisShardId(), at.number(), inclusive,
                provider.getPublishedTimestamp());
    }

    @Override
    public KinesisMessiCursor cursorAt(MessiMessage message) {
        return cursorOfMessage(message, true);
    }

    @Override
    public KinesisMessiCursor cursorAfter(MessiMessage message) {
        return cursorOfMessage(message, false);
    }

    @Override
    public MessiCursor cursorAtLastMessage() {
        throw new UnsupportedOperationException("Kinesis cannot tell which record is the last");
    }

    /**
     * The time of the call: records that arrive from now on.
     */
    @Override
    public MessiCursor cursorAfterLastMessage() {
        return cursorOf().providerTimestamp(Instant.now()).inclusive(true).build();
    }

    @Override
    public MessiCursor cursorHead() {
        return cursorOf().now().build();
    }

    @Override
    public MessiCursor cursorAtTrimHorizon() {
        return cursorOf().oldest().build();
    }

    @Override
    public KinesisMessiTopic topic() {
        return topic;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public synchronized void close() {
        closed = true;
        consumers.forEach(KinesisMessiStreamingConsumer::close);
        consumers.clear();
    }
}
