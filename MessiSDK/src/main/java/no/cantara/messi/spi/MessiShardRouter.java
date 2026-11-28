package no.cantara.messi.spi;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * The routing of partition keys to shards, shared by the providers that choose the shard themselves. The rule is part
 * of the stored format and must not change: the first 8 bytes of the MD5 of the key's UTF-8 bytes, as an unsigned
 * number, modulo the shard count. A message without a partition key goes to shard 0.
 */
public final class MessiShardRouter {

    private MessiShardRouter() {
    }

    /**
     * @return the shard index in {@code [0, shardCount)}
     */
    public static int shardIndexOf(String partitionKey, int shardCount) {
        if (shardCount < 1) {
            throw new IllegalArgumentException("shardCount must be at least 1: " + shardCount);
        }
        if (shardCount == 1 || partitionKey == null) {
            return 0;
        }
        try {
            byte[] digest = MessageDigest.getInstance("MD5").digest(partitionKey.getBytes(StandardCharsets.UTF_8));
            return (int) Long.remainderUnsigned(ByteBuffer.wrap(digest).getLong(), shardCount);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
