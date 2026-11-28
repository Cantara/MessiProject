package no.cantara.messi.avro;

import no.cantara.messi.api.MessiException;
import java.util.concurrent.TimeUnit;
import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiTopic;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

/**
 * A handle on a topic of the Avro engine. Its shards are {@code 0} to one less than its shard count.
 */
public class AvroMessiTopic implements MessiTopic {

    private final AvroMessiClient client;
    private final String name;
    private final Set<AvroMessiProducer> producers = new HashSet<>(); // guarded by this
    private final Map<String, AvroMessiShard> shards = new HashMap<>(); // guarded by this
    private volatile boolean closed;

    AvroMessiTopic(AvroMessiClient client, String name) {
        this.client = client;
        this.name = name;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public synchronized AvroMessiProducer producer() {
        requireOpen();
        AvroMessiProducer producer = new AvroMessiProducer(this, client.createTopic(name));
        producers.add(producer);
        client.opened(producer);
        return producer;
    }

    synchronized void closed(AvroMessiProducer producer) {
        producers.remove(producer);
        notifyAll();
        client.released(producer);
    }

    /**
     * Wait for producers that another thread is closing.
     */
    private synchronized void awaitProducers() {
        long end = System.nanoTime() + client.closeWaitNanos();
        while (!producers.isEmpty()) {
            long left = end - System.nanoTime();
            if (left <= 0) {
                throw new MessiException("Producers of topic " + name + " are still closing");
            }
            try {
                TimeUnit.NANOSECONDS.timedWait(this, left);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new MessiException("Interrupted while the producers of topic " + name + " closed", e);
            }
        }
    }

    @Override
    public List<String> shards() {
        requireOpen();
        return IntStream.range(0, client.shardCount(name)).mapToObj(Integer::toString).toList();
    }

    @Override
    public synchronized AvroMessiShard shardOf(String shardId) {
        requireOpen();
        AvroMessiShard shard = shards.get(shardId);
        if (shard == null || shard.isClosed()) {
            // every topic has shard 0, so that one needs no look at the store
            if (!"0".equals(shardId) && !shards().contains(shardId)) {
                throw new IllegalArgumentException(String.format("Topic %s has no shard %s", name, shardId));
            }
            shard = new AvroMessiShard(this, shardId);
            shards.put(shardId, shard);
        }
        return shard;
    }

    @Override
    public AvroMessiMetadataClient metadata() {
        requireOpen();
        return new AvroMessiMetadataClient(client, name);
    }

    @Override
    public AvroMessiClient client() {
        return client;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        List<AvroMessiProducer> open;
        List<AvroMessiShard> openShards;
        synchronized (this) {
            closed = true;
            open = new ArrayList<>(producers);
            openShards = new ArrayList<>(shards.values());
        }
        RuntimeException problem = null;
        for (AvroMessiProducer producer : open) {
            try {
                producer.close();
            } catch (RuntimeException e) {
                problem = AvroMessiClient.collect(problem, e);
            }
        }
        try {
            awaitProducers();
        } catch (MessiException e) {
            problem = AvroMessiClient.collect(problem, e);
        }
        openShards.forEach(AvroMessiShard::close);
        if (problem != null) {
            throw problem;
        }
    }

    private void requireOpen() {
        client.requireOpen();
        if (closed) {
            throw new MessiClosedException("Topic " + name + " is closed");
        }
    }
}
