package no.cantara.messi.tck;

import no.cantara.messi.api.MessiTopicCheckpoint;
import no.cantara.messi.api.MessiCursor;
import no.cantara.messi.api.MessiNotCompatibleCursorException;
import no.cantara.messi.api.MessiShard;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiShardRouter;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

/**
 * Topics with more than one shard: routing by partition key, order per shard, and cursors that stay on their shard.
 */
public abstract class MessiShardTck extends AbstractMessiTck {

    /**
     * Whether the provider routes with {@link MessiShardRouter}. A technology with its own routing says false.
     */
    protected boolean routesWithMessiShardRouter() {
        return true;
    }

    private List<MessiMessage> drain(MessiShard from) throws InterruptedException {
        List<MessiMessage> received = new ArrayList<>();
        try (MessiStreamingConsumer consumer = from.streamingConsumer(from.cursorAtTrimHorizon())) {
            MessiMessage message = consumer.receive((int) patience().toMillis() / 5, TimeUnit.MILLISECONDS);
            while (message != null) {
                received.add(message);
                message = consumer.receive((int) silence().toMillis(), TimeUnit.MILLISECONDS);
            }
        }
        return received;
    }

    @Test
    @Requires({Capability.MULTI_SHARD, Capability.STREAMING, Capability.RETAINS})
    public void thatAPartitionKeyAlwaysGoesToTheSameShard() throws Exception {
        List<String> shards = topic.shards();
        assertTrue(shards.size() > 1, "the topic must have several shards: " + shards);
        List<MessiMessage> messages = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            messages.add(message("k" + (i % 10) + "-" + (i / 10)).toBuilder().setPartitionKey("k" + (i % 10)).build());
        }
        publish(messages.toArray(new MessiMessage[0]));

        int total = 0;
        int usedShards = 0;
        for (String shardId : shards) {
            List<MessiMessage> received = drain(topic.shardOf(shardId));
            total += received.size();
            usedShards += received.isEmpty() ? 0 : 1;
            for (MessiMessage message : received) {
                assertEquals(message.getProvider().getShardId(), shardId);
                if (routesWithMessiShardRouter()) {
                    assertEquals(shards.get(MessiShardRouter.shardIndexOf(message.getPartitionKey(), shards.size())), shardId);
                }
            }
            for (int key = 0; key < 10; key++) {
                String partitionKey = "k" + key;
                List<String> ids = externalIds(received.stream().filter(m -> m.getPartitionKey().equals(partitionKey)).collect(java.util.stream.Collectors.toList()));
                if (!ids.isEmpty()) {
                    List<String> expected = new ArrayList<>();
                    for (int i = 0; i < 6; i++) {
                        expected.add(partitionKey + "-" + i);
                    }
                    assertEquals(ids, expected, "all messages of a key are on one shard, in order");
                }
            }
        }
        assertEquals(total, 60);
        assertTrue(usedShards > 1, "ten keys should not all land on one shard");
    }

    private static List<MessiMessage> keyed(int round) {
        List<MessiMessage> messages = new ArrayList<>();
        for (int key = 0; key < 10; key++) {
            messages.add(message("k" + key + "-" + round).toBuilder().setPartitionKey("k" + key).build());
        }
        return messages;
    }

    @Test
    @Requires({Capability.MULTI_SHARD, Capability.STREAMING, Capability.RETAINS})
    public void thatATopicCheckpointResumesEveryShard() throws Exception {
        publish(keyed(0).toArray(new MessiMessage[0]));
        MessiTopicCheckpoint checkpoint = MessiTopicCheckpoint.empty();
        int total = 0;
        for (String shardId : topic.shards()) {
            MessiShard one = topic.shardOf(shardId);
            try (MessiStreamingConsumer consumer = one.streamingConsumer(checkpoint.cursorFor(one))) {
                MessiMessage message = consumer.receive((int) patience().toMillis() / 5, TimeUnit.MILLISECONDS);
                while (message != null) {
                    total++;
                    message = consumer.receive((int) silence().toMillis(), TimeUnit.MILLISECONDS);
                }
                checkpoint = checkpoint.with(shardId, consumer.currentPosition());
            }
        }
        assertEquals(total, 10);
        String stored = checkpoint.checkpoint();

        publish(keyed(1).toArray(new MessiMessage[0]));
        List<String> resumed = new ArrayList<>();
        for (String shardId : topic.shards()) {
            MessiShard one = topic.shardOf(shardId);
            try (MessiStreamingConsumer consumer = one.streamingConsumer(MessiTopicCheckpoint.parse(stored).cursorFor(one))) {
                MessiMessage message = consumer.receive((int) patience().toMillis() / 5, TimeUnit.MILLISECONDS);
                while (message != null) {
                    resumed.add(message.getExternalId());
                    message = consumer.receive((int) silence().toMillis(), TimeUnit.MILLISECONDS);
                }
            }
        }
        java.util.Collections.sort(resumed);
        assertEquals(resumed, externalIds(keyed(1)));
    }

    @Test
    @Requires({Capability.MULTI_SHARD, Capability.STREAMING, Capability.RETAINS})
    public void thatKeysStayOnTheirShardAcrossProducers() throws Exception {
        publish(keyed(0).toArray(new MessiMessage[0]));
        publish(keyed(1).toArray(new MessiMessage[0]));
        publish(message("no key"));
        int total = 0;
        for (String shardId : topic.shards()) {
            List<MessiMessage> received = drain(topic.shardOf(shardId));
            total += received.size();
            List<String> keys = received.stream().filter(MessiMessage::hasPartitionKey)
                    .map(MessiMessage::getPartitionKey).collect(java.util.stream.Collectors.toList());
            for (String key : keys) {
                assertEquals(java.util.Collections.frequency(keys, key), 2, "both rounds of " + key + " on one shard");
            }
            assertEquals(received.stream().anyMatch(m -> !m.hasPartitionKey()), shardId.equals(topic.shards().get(0)),
                    "a message without a key goes to the first shard");
        }
        assertEquals(total, 21);
    }

    @Test
    @Requires({Capability.MULTI_SHARD, Capability.STREAMING, Capability.RETAINS})
    public void thatACheckpointStaysOnItsShard() throws Exception {
        List<String> shards = topic.shards();
        MessiShard first = topic.shardOf(shards.get(0));
        MessiShard second = topic.shardOf(shards.get(1));
        publish(message("no key"));
        String checkpoint;
        try (MessiStreamingConsumer consumer = first.streamingConsumer(first.cursorAtTrimHorizon())) {
            assertNotNull(consumer.receive((int) patience().toMillis(), TimeUnit.MILLISECONDS));
            checkpoint = consumer.currentPosition().checkpoint();
        }
        assertThrows(MessiNotCompatibleCursorException.class,
                () -> second.streamingConsumer(second.cursorOfCheckpoint(checkpoint)));
    }

    @Test
    @Requires({Capability.MULTI_SHARD, Capability.STREAMING, Capability.RETAINS})
    public void thatACursorStaysOnItsShard() throws Exception {
        List<String> shards = topic.shards();
        MessiShard first = topic.shardOf(shards.get(0));
        MessiShard second = topic.shardOf(shards.get(1));
        MessiCursor cursor = first.cursorAtTrimHorizon();
        assertThrows(MessiNotCompatibleCursorException.class, () -> second.streamingConsumer(cursor));
    }
}
