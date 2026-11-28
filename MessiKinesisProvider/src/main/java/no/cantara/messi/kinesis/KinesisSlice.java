package no.cantara.messi.kinesis;

import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiShardRouter;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * A shard of Messi on Kinesis: the {@code index}-th of {@code count} equal parts of the hash key space of the stream.
 * {@link MessiShardRouter} says which shard a partition key belongs to, and the producer gives Kinesis a hash key
 * inside that part. So the shards of a topic stay the same however its stream is split and merged.
 * <p>
 * The hash keys used keep a small distance from the edges of the part: the Kinesis shards of a new stream do not meet
 * exactly where the parts do. How a record is placed is part of the stored format and must not change.
 */
record KinesisSlice(int index, int count) {

    private static final BigInteger HASH_KEYS = BigInteger.ONE.shiftLeft(128);
    private static final int MARGIN_SHIFT = 20;

    static String keyOf(MessiMessage message) {
        return message.hasPartitionKey() ? message.getPartitionKey() : null;
    }

    static KinesisSlice of(String partitionKey, int count) {
        return new KinesisSlice(MessiShardRouter.shardIndexOf(partitionKey, count), count);
    }

    private BigInteger width() {
        return HASH_KEYS.divide(BigInteger.valueOf(count));
    }

    private BigInteger start(int part) {
        return HASH_KEYS.multiply(BigInteger.valueOf(part)).divide(BigInteger.valueOf(count));
    }

    BigInteger lowest() {
        return start(index).add(width().shiftRight(MARGIN_SHIFT));
    }

    BigInteger highest() {
        return start(index + 1).subtract(BigInteger.ONE).subtract(width().shiftRight(MARGIN_SHIFT));
    }

    boolean intersects(BigInteger from, BigInteger to) {
        return from.compareTo(highest()) <= 0 && to.compareTo(lowest()) >= 0;
    }

    boolean contains(MessiMessage message) {
        return MessiShardRouter.shardIndexOf(keyOf(message), count) == index;
    }

    /**
     * The hash key of a record of this shard; a message without a partition key gets the lowest one.
     */
    BigInteger hashKey(String partitionKey) {
        if (partitionKey == null) {
            return lowest();
        }
        try {
            byte[] digest = MessageDigest.getInstance("MD5").digest(partitionKey.getBytes(StandardCharsets.UTF_8));
            return lowest().add(new BigInteger(1, digest).mod(highest().subtract(lowest()).add(BigInteger.ONE)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
