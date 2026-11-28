package no.cantara.messi.kinesis;

import software.amazon.awssdk.services.kinesis.model.Shard;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The retained Kinesis shards that hold records of one Messi shard, and which came from which. A Kinesis shard is read
 * after those it came from: after a split the parent, after a merge both parents.
 */
final class KinesisShardGraph {

    private static final Pattern SHARD_ID = Pattern.compile("shardId-(\\d{12})");

    private final Map<String, Shard> all;
    private final Map<String, Shard> relevant = new TreeMap<>(); // by id, so parents come before children

    KinesisShardGraph(Map<String, Shard> all, KinesisSlice slice) {
        this.all = all;
        all.forEach((id, shard) -> {
            if (slice.intersects(new BigInteger(shard.hashKeyRange().startingHashKey()),
                    new BigInteger(shard.hashKeyRange().endingHashKey()))) {
                relevant.put(id, shard);
            }
        });
    }

    boolean isRetained(String shardId) {
        return all.containsKey(shardId);
    }

    boolean isRelevant(String shardId) {
        return relevant.containsKey(shardId);
    }

    /**
     * A shard that is not retained any more, rather than one the stream never had: shard numbers only grow.
     */
    boolean mayHaveExpired(String shardId) {
        Matcher matcher = SHARD_ID.matcher(shardId);
        if (!matcher.matches()) {
            return false;
        }
        long index = Long.parseLong(matcher.group(1));
        return all.keySet().stream()
                .map(SHARD_ID::matcher)
                .anyMatch(other -> other.matches() && Long.parseLong(other.group(1)) > index);
    }

    private List<String> parentsOf(String shardId) {
        Shard shard = relevant.get(shardId);
        List<String> parents = new ArrayList<>(2);
        if (shard != null) {
            for (String parent : new String[]{shard.parentShardId(), shard.adjacentParentShardId()}) {
                if (parent != null && relevant.containsKey(parent)) {
                    parents.add(parent);
                }
            }
        }
        return parents;
    }

    /**
     * Every shard that has to be read to its end before this one.
     */
    Set<String> ancestorsOf(String shardId) {
        Set<String> ancestors = new LinkedHashSet<>();
        Deque<String> unvisited = new ArrayDeque<>(parentsOf(shardId));
        while (!unvisited.isEmpty()) {
            String next = unvisited.pop();
            if (ancestors.add(next)) {
                unvisited.addAll(parentsOf(next));
            }
        }
        return ancestors;
    }

    /**
     * The shards that followed one, whether or not it is still retained itself.
     */
    List<String> childrenOf(String shardId) {
        return relevant.values().stream()
                .filter(shard -> shardId.equals(shard.parentShardId()) || shardId.equals(shard.adjacentParentShardId()))
                .map(Shard::shardId)
                .toList();
    }

    boolean isOpen(String shardId) {
        Shard shard = all.get(shardId);
        return shard != null && shard.sequenceNumberRange().endingSequenceNumber() == null;
    }

    List<String> openShards() {
        return relevant.values().stream()
                .filter(shard -> shard.sequenceNumberRange().endingSequenceNumber() == null)
                .map(Shard::shardId)
                .toList();
    }

    /**
     * The shards whose range of sequence numbers holds the number.
     */
    List<String> shardsOfSequenceNumber(BigInteger sequenceNumber) {
        return relevant.values().stream()
                .filter(shard -> {
                    String end = shard.sequenceNumberRange().endingSequenceNumber();
                    return sequenceNumber.compareTo(new BigInteger(shard.sequenceNumberRange().startingSequenceNumber())) >= 0
                            && (end == null || sequenceNumber.compareTo(new BigInteger(end)) <= 0);
                })
                .map(Shard::shardId)
                .toList();
    }

    /**
     * Add what is missing from a set of positions: every shard that is neither one of them, nor read before one of them,
     * nor reached by following one of them, starts at {@code otherwise}. From no positions, that is the oldest retained
     * shards.
     */
    Map<String, KinesisPosition> complete(Map<String, KinesisPosition> positions, KinesisPosition otherwise) {
        Map<String, KinesisPosition> complete = new LinkedHashMap<>(positions);
        Set<String> done = new LinkedHashSet<>();
        positions.keySet().forEach(id -> done.addAll(ancestorsOf(id)));
        for (String id : relevant.keySet()) {
            if (!complete.containsKey(id) && !done.contains(id) && Collections.disjoint(ancestorsOf(id), complete.keySet())) {
                complete.put(id, otherwise);
            }
        }
        return complete;
    }
}
