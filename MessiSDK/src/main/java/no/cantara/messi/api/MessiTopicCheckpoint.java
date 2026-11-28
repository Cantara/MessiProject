package no.cantara.messi.api;

import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * A checkpoint of a whole topic: one for each shard that has been read. Immutable.
 * <pre>
 * checkpoint = checkpoint.with(shard.id(), consumer.currentPosition());
 * store(checkpoint.checkpoint());
 * ...
 * shard.streamingConsumer(MessiTopicCheckpoint.parse(stored).cursorFor(shard));
 * </pre>
 */
public final class MessiTopicCheckpoint {

    private static final String HEADER = "messi-topic-1";
    private static final MessiTopicCheckpoint EMPTY = new MessiTopicCheckpoint(new TreeMap<>());

    private final SortedMap<String, String> shards;

    private MessiTopicCheckpoint(SortedMap<String, String> shards) {
        this.shards = Collections.unmodifiableSortedMap(shards);
    }

    public static MessiTopicCheckpoint empty() {
        return EMPTY;
    }

    /**
     * @param checkpointByShard the checkpoint string of each shard
     */
    public static MessiTopicCheckpoint of(Map<String, String> checkpointByShard) {
        SortedMap<String, String> copy = new TreeMap<>();
        checkpointByShard.forEach((shard, checkpoint) ->
                copy.put(Objects.requireNonNull(shard, "shard"), Objects.requireNonNull(checkpoint, "checkpoint")));
        return new MessiTopicCheckpoint(copy);
    }

    /**
     * @param checkpoint what {@link #checkpoint()} returned
     */
    public static MessiTopicCheckpoint parse(String checkpoint) {
        String[] parts = Objects.requireNonNull(checkpoint, "checkpoint").split(";", -1);
        if (!parts[0].equals(HEADER)) {
            throw new IllegalArgumentException("Not a topic checkpoint: " + checkpoint);
        }
        SortedMap<String, String> shards = new TreeMap<>();
        for (int i = 1; i < parts.length; i++) {
            int equals = parts[i].indexOf('=');
            if (equals < 0) {
                throw new IllegalArgumentException("Not a topic checkpoint: " + checkpoint);
            }
            shards.put(decode(parts[i].substring(0, equals)), decode(parts[i].substring(equals + 1)));
        }
        return new MessiTopicCheckpoint(shards);
    }

    /**
     * @return a copy with the position of a shard set
     */
    public MessiTopicCheckpoint with(String shardId, MessiCursor position) {
        return with(shardId, position.checkpoint());
    }

    /**
     * @return a copy with the checkpoint of a shard set
     */
    public MessiTopicCheckpoint with(String shardId, String shardCheckpoint) {
        SortedMap<String, String> copy = new TreeMap<>(shards);
        copy.put(Objects.requireNonNull(shardId, "shardId"), Objects.requireNonNull(shardCheckpoint, "shardCheckpoint"));
        return new MessiTopicCheckpoint(copy);
    }

    /**
     * @return where to read the shard from: its checkpoint, or the oldest retained message if it has none
     */
    public MessiCursor cursorFor(MessiShard shard) {
        String shardCheckpoint = shards.get(shard.id());
        return shardCheckpoint == null ? shard.cursorAtTrimHorizon() : shard.cursorOfCheckpoint(shardCheckpoint);
    }

    /**
     * @return the checkpoint string of each shard, by shard id
     */
    public Map<String, String> shards() {
        return shards;
    }

    /**
     * @return the string to store; opaque, and read with {@link #parse(String)}
     */
    public String checkpoint() {
        StringBuilder result = new StringBuilder(HEADER);
        shards.forEach((shard, checkpoint) -> result.append(';').append(encode(shard)).append('=').append(encode(checkpoint)));
        return result.toString();
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private static String decode(String value) {
        return URLDecoder.decode(value, StandardCharsets.UTF_8);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof MessiTopicCheckpoint checkpoint && shards.equals(checkpoint.shards);
    }

    @Override
    public int hashCode() {
        return shards.hashCode();
    }

    @Override
    public String toString() {
        return "MessiTopicCheckpoint" + shards;
    }
}
