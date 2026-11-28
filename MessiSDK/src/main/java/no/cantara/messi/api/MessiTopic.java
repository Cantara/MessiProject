package no.cantara.messi.api;

import java.util.List;

/**
 * A handle of a topic: a named stream or queue, divided into one or more shards. Thread-safe.
 */
public interface MessiTopic extends AutoCloseable {

    /**
     * @return the name of the topic.
     */
    String name();

    /**
     * Create a producer on the topic.
     *
     * @return the producer.
     * @throws MessiClosedException if the topic or the client is closed
     */
    MessiProducer producer();

    /**
     * List the shards of the topic.
     *
     * @return the shard ids, or {@code null} if the provider does not expose shards. With {@code null}, only
     * {@link #firstShard()} exists. An empty list means the provider has shards but the topic does not exist yet.
     */
    default List<String> shards() {
        return null;
    }

    /**
     * The first shard of the topic, for the many uses that need only one.
     *
     * @return the first id of {@link #shards()}, or {@code "0"} if there is none. It can always be passed to
     * {@link #shardOf(String)}.
     */
    default String firstShard() {
        List<String> shards = shards();
        return shards == null || shards.isEmpty() ? "0" : shards.get(0);
    }

    /**
     * @param shardId an id from {@link #shards()}, or {@link #firstShard()}
     * @return the shard
     * @throws IllegalArgumentException if the topic has no such shard
     * @throws MessiClosedException     if the topic or the client is closed
     */
    MessiShard shardOf(String shardId);

    /**
     * @return the key/value store of the topic.
     */
    MessiMetadataClient metadata();

    /**
     * @return the client that this topic belongs to.
     */
    MessiClient client();

    boolean isClosed();

    /**
     * Close the producers, shards and consumers created through this handle. The stored messages stay.
     */
    @Override
    void close();
}
