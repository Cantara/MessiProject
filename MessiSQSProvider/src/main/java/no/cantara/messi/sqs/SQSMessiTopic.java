package no.cantara.messi.sqs;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiMetadataClient;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiTopic;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A handle on the queue of a topic.
 */
public class SQSMessiTopic implements MessiTopic {

    private final SQSMessiClient client;
    private final String name;
    private final Set<SQSMessiProducer> producers = ConcurrentHashMap.newKeySet();
    private SQSMessiShard shard;
    private volatile boolean closed;

    SQSMessiTopic(SQSMessiClient client, String name) {
        this.client = client;
        this.name = name;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public synchronized MessiProducer producer() {
        requireOpen();
        SQSMessiProducer producer = new SQSMessiProducer(client.sqs, client.queue(name), name, client.settings, producers::remove);
        producers.add(producer);
        return producer;
    }

    @Override
    public synchronized SQSMessiShard shardOf(String shardId) {
        requireOpen();
        if (!SQSMessageCodec.SHARD.equals(shardId)) {
            throw new IllegalArgumentException(String.format("Topic %s has no shard %s", name, shardId));
        }
        if (shard == null || shard.isClosed()) {
            shard = new SQSMessiShard(this);
        }
        return shard;
    }

    @Override
    public MessiMetadataClient metadata() {
        throw new UnsupportedOperationException("SQS has no topic metadata");
    }

    @Override
    public SQSMessiClient client() {
        return client;
    }

    private void requireOpen() {
        if (closed) {
            throw new MessiClosedException("The handle of topic " + name + " is closed");
        }
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    synchronized void beginClose() {
        if (shard != null) {
            shard.beginClose();
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (shard != null) {
            shard.close();
        }
        producers.forEach(SQSMessiProducer::close);
        producers.clear();
    }
}
