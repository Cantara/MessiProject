package no.cantara.messi.discard;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiTopic;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

public class DiscardingMessiTopic implements MessiTopic {

    private final DiscardingMessiClient client;
    private final String name;
    private final Consumer<DiscardingMessiTopic> closeAction;
    private final Set<AutoCloseable> children = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    DiscardingMessiTopic(DiscardingMessiClient client, String name, Consumer<DiscardingMessiTopic> closeAction) {
        this.client = client;
        this.name = name;
        this.closeAction = closeAction;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public synchronized DiscardingMessiProducer producer() {
        requireOpen();
        DiscardingMessiProducer producer = new DiscardingMessiProducer(name, children::remove);
        children.add(producer);
        return producer;
    }

    @Override
    public synchronized DiscardingMessiShard shardOf(String shardId) {
        requireOpen();
        if (!firstShard().equals(shardId)) {
            throw new IllegalArgumentException(String.format("Topic %s has no shard %s", name, shardId));
        }
        DiscardingMessiShard shard = new DiscardingMessiShard(this, shardId, children::remove);
        children.add(shard);
        return shard;
    }

    @Override
    public DiscardingMessiMetadataClient metadata() {
        return new DiscardingMessiMetadataClient(name);
    }

    @Override
    public DiscardingMessiClient client() {
        return client;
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
        for (AutoCloseable child : children.toArray(new AutoCloseable[0])) {
            if (child instanceof DiscardingMessiProducer) {
                ((DiscardingMessiProducer) child).close();
            } else {
                ((DiscardingMessiShard) child).close();
            }
        }
        children.clear();
        closeAction.accept(this);
    }

    private void requireOpen() {
        if (closed) {
            throw new MessiClosedException("Topic " + name + " is closed");
        }
    }
}
