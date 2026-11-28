package no.cantara.messi.memory;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiULIDUtils;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

public class MemoryMessiClient implements MessiClient {

    private final int shardCount;
    final long visibilityTimeoutMillis;
    private final long futureToleranceMillis;
    private final Map<String, MemoryTopicData> data = new ConcurrentHashMap<>();
    private final Map<String, MemoryMessiTopic> topics = new ConcurrentHashMap<>();
    private volatile boolean closed;

    public MemoryMessiClient() {
        this(1, 30_000, MessiULIDUtils.DEFAULT_FUTURE_TOLERANCE_MILLIS);
    }

    public MemoryMessiClient(int shardCount, long visibilityTimeoutMillis, long futureToleranceMillis) {
        if (shardCount < 1) {
            throw new IllegalArgumentException("memory.shard.count must be at least 1: " + shardCount);
        }
        this.shardCount = shardCount;
        this.visibilityTimeoutMillis = visibilityTimeoutMillis;
        this.futureToleranceMillis = futureToleranceMillis;
    }

    @Override
    public synchronized MemoryMessiTopic topicOf(String name) {
        Objects.requireNonNull(name, "name");
        if (closed) {
            throw new MessiClosedException("The client is closed");
        }
        MemoryMessiTopic topic = topics.get(name);
        if (topic == null || topic.isClosed()) {
            topic = new MemoryMessiTopic(this, data.computeIfAbsent(name, n -> new MemoryTopicData(n, shardCount, futureToleranceMillis)));
            topics.put(name, topic);
        }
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
        topics.values().forEach(MemoryMessiTopic::close);
        topics.clear();
        data.clear();
    }
}
