package no.cantara.messi.avro;

import no.cantara.messi.api.MessiException;
import java.util.concurrent.TimeUnit;
import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiTopic;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * A handle on a topic of the Avro engine. A topic has one shard, {@code 0}.
 */
public class AvroMessiTopic implements MessiTopic {

    static final String ONLY_SHARD = "0";

    private final AvroMessiClient client;
    private final String name;
    private final Set<AvroMessiProducer> producers = new HashSet<>(); // guarded by this
    private AvroMessiShard shard; // guarded by this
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
        AvroMessiProducer producer = new AvroMessiProducer(this, client.acquireWriter(name, ONLY_SHARD));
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
        return List.of(ONLY_SHARD);
    }

    @Override
    public synchronized AvroMessiShard shardOf(String shardId) {
        requireOpen();
        if (!ONLY_SHARD.equals(shardId)) {
            throw new IllegalArgumentException(String.format("Topic %s has no shard %s", name, shardId));
        }
        if (shard == null || shard.isClosed()) {
            shard = new AvroMessiShard(this, shardId);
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
        AvroMessiShard openShard;
        synchronized (this) {
            closed = true;
            open = new ArrayList<>(producers);
            openShard = shard;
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
        if (openShard != null) {
            openShard.close();
        }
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
