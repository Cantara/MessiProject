package no.cantara.messi.memory;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiTopic;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class MemoryMessiTopic implements MessiTopic {

    private final MemoryMessiClient client;
    final MemoryTopicData data;
    private final Set<MemoryMessiProducer> producers = ConcurrentHashMap.newKeySet();
    private final Map<String, MemoryMessiShard> shards = new ConcurrentHashMap<>();
    private volatile boolean closed;

    MemoryMessiTopic(MemoryMessiClient client, MemoryTopicData data) {
        this.client = client;
        this.data = data;
    }

    @Override
    public String name() {
        return data.name;
    }

    @Override
    public synchronized MemoryMessiProducer producer() {
        requireOpen();
        MemoryMessiProducer producer = new MemoryMessiProducer(this, producers::remove);
        producers.add(producer);
        return producer;
    }

    @Override
    public List<String> shards() {
        List<String> ids = new ArrayList<>(data.shards.size());
        data.shards.forEach(shard -> ids.add(shard.id));
        return ids;
    }

    @Override
    public synchronized MemoryMessiShard shardOf(String shardId) {
        requireOpen();
        MemoryMessiShard shard = shards.get(shardId);
        if (shard == null || shard.isClosed()) {
            MemoryShardData shardData = data.shards.stream()
                    .filter(candidate -> candidate.id.equals(shardId))
                    .findFirst()
                    .orElseThrow(() -> new IllegalArgumentException(String.format("Topic %s has no shard %s", data.name, shardId)));
            shard = new MemoryMessiShard(this, shardData, client.visibilityTimeoutMillis);
            shards.put(shardId, shard);
        }
        return shard;
    }

    @Override
    public MemoryMessiMetadataClient metadata() {
        return new MemoryMessiMetadataClient(data);
    }

    @Override
    public MemoryMessiClient client() {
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
        new ArrayList<>(producers).forEach(MemoryMessiProducer::close);
        shards.values().forEach(MemoryMessiShard::close);
        shards.clear();
    }

    private void requireOpen() {
        if (closed) {
            throw new MessiClosedException("Topic " + data.name + " is closed");
        }
    }
}
