package no.cantara.messi.avro;

import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiPartialPublishException;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiMessages;
import no.cantara.messi.spi.MessiSerialExecutor;
import no.cantara.messi.spi.MessiShardRouter;
import no.cantara.messi.spi.MessiUlidSequence;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * A producer of the Avro engine. When {@code publish} returns, the messages are in a file on local disk and survive a
 * crash of the process; they are in the store, and readable, once the window is uploaded. {@code close} uploads them
 * and throws if it cannot.
 * <p>
 * Each shard has its own writer. In a topic of several shards a writer is taken when something is first published to
 * its shard, so that processes with their own keys can write different shards; a shard still has one writer at a
 * time. A call that spans shards is stored shard by shard, and can be partly published.
 */
public class AvroMessiProducer implements MessiProducer {

    private final AvroMessiTopic topic;
    private final AvroShardWriter[] writers; // by shard, null until taken; guarded by this
    private final MessiSerialExecutor async;
    private volatile boolean closed;
    private boolean released; // guarded by this

    AvroMessiProducer(AvroMessiTopic topic, int shardCount) {
        this.topic = topic;
        this.writers = new AvroShardWriter[shardCount];
        this.async = new MessiSerialExecutor("messi-avro-producer-" + topic.name());
        try {
            for (int shard = 0; shard < shardCount; shard++) {
                // with one shard there is nothing to wait for; leftovers of a crash are uploaded at once
                if (shardCount == 1
                        || AvroShardWriter.hasLeftovers(topic.client().settings(), topic.name(), Integer.toString(shard))) {
                    writer(shard);
                }
            }
        } catch (RuntimeException e) {
            try {
                release();
            } catch (RuntimeException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    @Override
    public String topic() {
        return topic.name();
    }

    @Override
    public void publish(MessiMessage... messages) throws MessiClosedException {
        requireOpen();
        try {
            async.awaitSubmitted();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MessiException("Interrupted while waiting for publishAsync", e);
        }
        write(messages);
    }

    private void write(MessiMessage[] messages) {
        MessiMessages.requireNonNull(messages);
        if (messages.length == 0) {
            return;
        }
        if (writers.length == 1) {
            writer(0).publish(messages);
        } else {
            writeByShard(messages);
        }
    }

    private void writeByShard(MessiMessage[] messages) {
        // refuse the whole call before anything of it is stored
        MessiUlidSequence validator = new MessiUlidSequence(topic.client().settings().futureToleranceMillis(),
                MessiULIDUtils.beginningOfTime());
        Map<Integer, List<MessiMessage>> byShard = new LinkedHashMap<>();
        for (MessiMessage message : messages) {
            validator.validate(message);
            int shard = MessiShardRouter.shardIndexOf(message.hasPartitionKey() ? message.getPartitionKey() : null,
                    writers.length);
            byShard.computeIfAbsent(shard, s -> new ArrayList<>()).add(message);
        }
        // a conflict shows when a writer is taken, so take all of them before writing any
        Map<AvroShardWriter, List<MessiMessage>> work = new LinkedHashMap<>();
        byShard.forEach((shard, group) -> work.put(writer(shard), group));

        List<MessiMessage> published = new ArrayList<>();
        List<List<MessiMessage>> groups = new ArrayList<>(work.values());
        int done = 0;
        for (Map.Entry<AvroShardWriter, List<MessiMessage>> entry : work.entrySet()) {
            try {
                published.addAll(entry.getKey().publish(entry.getValue().toArray(new MessiMessage[0])));
                done++;
            } catch (RuntimeException e) {
                if (published.isEmpty()) {
                    throw e;
                }
                List<MessiMessage> unpublished = new ArrayList<>();
                groups.subList(done, groups.size()).forEach(group -> group.forEach(message -> unpublished.add(identified(message))));
                throw new MessiPartialPublishException(String.format("%d of %d messages were published to topic %s: %s",
                        published.size(), messages.length, topic.name(), e.getMessage()), e, published, unpublished);
            }
        }
    }

    private static MessiMessage identified(MessiMessage message) {
        if (message.hasUlid()) {
            return message;
        }
        return message.toBuilder().setUlid(MessiULIDUtils.toMessiUlid(new ULID().nextValue())).build();
    }

    private synchronized AvroShardWriter writer(int shard) {
        if (released) {
            throw new MessiClosedException("The producer is closed");
        }
        if (writers[shard] == null) {
            writers[shard] = topic.client().acquireWriter(topic.name(), Integer.toString(shard));
        }
        return writers[shard];
    }

    @Override
    public synchronized CompletableFuture<Void> publishAsync(MessiMessage... messages) {
        requireOpen();
        MessiMessages.requireNonNull(messages);
        MessiMessage[] copy = messages.clone();
        return async.submit(stop -> {
            write(copy);
            return null;
        }, null);
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
        }
        try {
            async.drainAndClose();
            release();
        } finally {
            topic.closed(this);
        }
    }

    private void release() {
        List<AvroShardWriter> taken = new ArrayList<>();
        synchronized (this) {
            released = true;
            for (AvroShardWriter writer : writers) {
                if (writer != null) {
                    taken.add(writer);
                }
            }
        }
        RuntimeException problem = null;
        for (AvroShardWriter writer : taken) {
            try {
                topic.client().releaseWriter(writer);
            } catch (RuntimeException e) {
                problem = AvroMessiClient.collect(problem, e);
            }
        }
        if (problem != null) {
            throw problem;
        }
    }

    private void requireOpen() {
        if (closed) {
            throw new MessiClosedException("The producer is closed");
        }
    }
}
