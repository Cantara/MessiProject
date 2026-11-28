package no.cantara.messi.sqs;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiCursor;
import no.cantara.messi.api.MessiQueuingConsumer;
import no.cantara.messi.api.MessiShard;
import no.cantara.messi.protos.MessiMessage;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A queue has no positions: there are no cursors and no streaming.
 */
public class SQSMessiShard implements MessiShard {

    private final SQSMessiTopic topic;
    private final Set<SQSMessiQueuingConsumer> consumers = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    SQSMessiShard(SQSMessiTopic topic) {
        this.topic = topic;
    }

    @Override
    public String id() {
        return SQSMessageCodec.SHARD;
    }

    @Override
    public boolean supportsQueuing() {
        return true;
    }

    @Override
    public synchronized MessiQueuingConsumer queuingConsumer() {
        if (closed) {
            throw new MessiClosedException("The shard handle is closed");
        }
        SQSMessiClient client = topic.client();
        SQSMessiQueuingConsumer consumer = new SQSMessiQueuingConsumer(client.sqs, client.queue(topic.name()).url(), this,
                client.settings, consumers::remove);
        consumers.add(consumer);
        return consumer;
    }

    private static UnsupportedOperationException noCursors() {
        return new UnsupportedOperationException("SQS has no cursors");
    }

    @Override
    public MessiCursor.Builder cursorOf() {
        throw noCursors();
    }

    @Override
    public MessiCursor cursorOfCheckpoint(String checkpoint) {
        throw noCursors();
    }

    @Override
    public MessiCursor cursorAt(MessiMessage message) {
        throw noCursors();
    }

    @Override
    public MessiCursor cursorAfter(MessiMessage message) {
        throw noCursors();
    }

    @Override
    public MessiCursor cursorAtLastMessage() {
        throw noCursors();
    }

    @Override
    public MessiCursor cursorAfterLastMessage() {
        throw noCursors();
    }

    @Override
    public MessiCursor cursorHead() {
        throw noCursors();
    }

    @Override
    public MessiCursor cursorAtTrimHorizon() {
        throw noCursors();
    }

    @Override
    public SQSMessiTopic topic() {
        return topic;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    synchronized void beginClose() {
        closed = true;
        consumers.forEach(SQSMessiQueuingConsumer::beginClose);
    }

    @Override
    public synchronized void close() {
        beginClose(); // all at once, so that they are waited for together
        consumers.forEach(SQSMessiQueuingConsumer::close);
        consumers.clear();
    }
}
