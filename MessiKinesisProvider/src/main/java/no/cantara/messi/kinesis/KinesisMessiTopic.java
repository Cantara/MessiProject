package no.cantara.messi.kinesis;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiMetadataClient;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiTopic;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;

/**
 * A handle on the stream of a topic.
 */
public class KinesisMessiTopic implements MessiTopic {

    private final KinesisMessiClient client;
    private final String name;
    private final Set<KinesisMessiProducer> producers = ConcurrentHashMap.newKeySet();
    private final Map<String, KinesisMessiShard> shards = new HashMap<>();
    private volatile boolean closed;

    KinesisMessiTopic(KinesisMessiClient client, String name) {
        this.client = client;
        this.name = name;
    }

    @Override
    public String name() {
        return name;
    }

    KinesisStream stream() {
        return client.stream(name);
    }

    @Override
    public synchronized MessiProducer producer() {
        requireOpen();
        KinesisStream stream = stream();
        stream.ready();
        KinesisMessiProducer producer = new KinesisMessiProducer(client.kinesis, stream, name, client.settings, producers::remove);
        producers.add(producer);
        return producer;
    }

    @Override
    public List<String> shards() {
        requireOpen();
        return IntStream.range(0, stream().shardCount()).mapToObj(Integer::toString).toList();
    }

    @Override
    public synchronized KinesisMessiShard shardOf(String shardId) {
        requireOpen();
        KinesisMessiShard shard = shards.get(shardId);
        if (shard == null || shard.isClosed()) {
            KinesisSlice slice = stream().sliceOf(shardId);
            if (slice == null) {
                throw new IllegalArgumentException(String.format("Topic %s has no shard %s", name, shardId));
            }
            shard = new KinesisMessiShard(this, slice);
            shards.put(shardId, shard);
        }
        return shard;
    }

    @Override
    public MessiMetadataClient metadata() {
        throw new UnsupportedOperationException("Kinesis has no topic metadata");
    }

    @Override
    public KinesisMessiClient client() {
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

    @Override
    public synchronized void close() {
        closed = true;
        shards.values().forEach(KinesisMessiShard::close);
        shards.clear();
        producers.forEach(KinesisMessiProducer::close);
        producers.clear();
    }
}
