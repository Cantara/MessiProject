package no.cantara.messi.kinesis;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiCursor;
import no.cantara.messi.api.MessiNotCompatibleCursorException;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiShard;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.api.MessiTopic;
import no.cantara.messi.protos.MessiMessage;
import org.testng.annotations.Test;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.model.Shard;
import software.amazon.awssdk.services.kinesis.model.StreamStatus;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

/**
 * A stream that is split and merged while it is used.
 */
public class KinesisReshardTest {

    private static final int KEYS = 8;

    private static String newTopic() {
        return "reshard-" + UUID.randomUUID().toString().substring(0, 13);
    }

    /**
     * Round {@code r} of messages: one per partition key, named {@code key-r}.
     */
    private static void publishRound(MessiTopic topic, int round) {
        try (MessiProducer producer = topic.producer()) {
            List<MessiMessage> messages = new ArrayList<>();
            for (int key = 0; key < KEYS; key++) {
                messages.add(MessiMessage.newBuilder().setPartitionKey("key" + key).setExternalId("key" + key + "-" + round).build());
            }
            producer.publish(messages);
        }
    }

    private static void waitUntilActive(KinesisClient kinesis, String stream) throws InterruptedException {
        Thread.sleep(200);
        while (kinesis.describeStreamSummary(r -> r.streamName(stream)).streamDescriptionSummary().streamStatus() != StreamStatus.ACTIVE) {
            Thread.sleep(100);
        }
    }

    private static List<Shard> shards(KinesisClient kinesis, String stream) {
        return kinesis.listShards(r -> r.streamName(stream)).shards();
    }

    private static void split(KinesisClient kinesis, String stream, String shardId) throws InterruptedException {
        Shard shard = shards(kinesis, stream).stream().filter(s -> s.shardId().equals(shardId)).findFirst().orElseThrow();
        BigInteger middle = new BigInteger(shard.hashKeyRange().startingHashKey())
                .add(new BigInteger(shard.hashKeyRange().endingHashKey())).shiftRight(1);
        kinesis.splitShard(r -> r.streamName(stream).shardToSplit(shardId).newStartingHashKey(middle.toString()));
        waitUntilActive(kinesis, stream);
    }

    private static void merge(KinesisClient kinesis, String stream, String first, String second) throws InterruptedException {
        kinesis.mergeShards(r -> r.streamName(stream).shardToMerge(first).adjacentShardToMerge(second));
        waitUntilActive(kinesis, stream);
    }

    /**
     * Receive until nothing more arrives for a while.
     */
    private static List<MessiMessage> drain(MessiStreamingConsumer consumer) throws InterruptedException {
        List<MessiMessage> received = new ArrayList<>();
        MessiMessage message;
        while ((message = consumer.receive(2, TimeUnit.SECONDS)) != null) {
            received.add(message);
        }
        return received;
    }

    private static List<String> expected(int fromRound, int toRound) {
        List<String> ids = new ArrayList<>();
        for (int round = fromRound; round <= toRound; round++) {
            for (int key = 0; key < KEYS; key++) {
                ids.add("key" + key + "-" + round);
            }
        }
        return ids.stream().sorted().toList();
    }

    private static List<String> ids(List<MessiMessage> messages) {
        return messages.stream().map(MessiMessage::getExternalId).sorted().toList();
    }

    private static void assertOrderPerKey(List<MessiMessage> received) {
        Map<String, Integer> last = new HashMap<>();
        for (MessiMessage message : received) {
            String[] parts = message.getExternalId().split("-");
            int round = Integer.parseInt(parts[1]);
            assertTrue(round > last.getOrDefault(parts[0], -1), "out of order: " + message.getExternalId());
            last.put(parts[0], round);
        }
    }

    @Test
    public void thatAConsumerFollowsASplitWithoutLossOrRepeats() throws Exception {
        String name = newTopic();
        try (MessiClient client = KinesisUnderTest.create(); KinesisClient kinesis = KinesisUnderTest.kinesisClient()) {
            MessiTopic topic = client.topicOf(name);
            publishRound(topic, 0);
            publishRound(topic, 1);
            String parent = topic.firstShard();
            MessiShard shard = topic.shardOf(parent);
            List<MessiMessage> received = new ArrayList<>();
            try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
                for (int i = 0; i < 5; i++) {
                    received.add(consumer.receive(10, TimeUnit.SECONDS));
                }
                split(kinesis, "messi-" + name, parent);
                publishRound(topic, 2);
                publishRound(topic, 3);
                received.addAll(drain(consumer));
                publishRound(topic, 4);
                received.addAll(drain(consumer));
            }
            assertEquals(ids(received), expected(0, 4));
            assertOrderPerKey(received);
            assertEquals(received.stream().map(m -> m.getProvider().getShardId()).distinct().count(), 3, "parent and two children");
            assertEquals(topic.shards(), List.of(parent), "the shard of Messi is the lineage");
        }
    }

    @Test
    public void thatCheckpointsAndCursorsHoldAcrossASplit() throws Exception {
        String name = newTopic();
        try (MessiClient client = KinesisUnderTest.create(); KinesisClient kinesis = KinesisUnderTest.kinesisClient()) {
            MessiTopic topic = client.topicOf(name);
            publishRound(topic, 0);
            String parent = topic.firstShard();
            MessiShard shard = topic.shardOf(parent);
            split(kinesis, "messi-" + name, parent);
            publishRound(topic, 1);
            publishRound(topic, 2);

            // stop in the middle of the children, and resume
            List<MessiMessage> received = new ArrayList<>();
            String checkpoint;
            try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
                for (int i = 0; i < KEYS + 5; i++) {
                    received.add(consumer.receive(10, TimeUnit.SECONDS));
                }
                checkpoint = consumer.currentPosition().checkpoint();
            }
            try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOfCheckpoint(checkpoint))) {
                received.addAll(drain(consumer));
            }
            assertEquals(ids(received), expected(0, 2), "no loss and no repeats: " + checkpoint);
            assertOrderPerKey(received);

            // a cursor at a message of one child: that child from there, its sibling from the start
            MessiMessage inChild = received.get(received.size() - 1);
            MessiCursor after = shard.cursorOfCheckpoint(shard.cursorAfter(inChild).checkpoint());
            try (MessiStreamingConsumer consumer = shard.streamingConsumer(after)) {
                List<MessiMessage> rest = drain(consumer);
                assertTrue(rest.stream().noneMatch(m -> m.getProvider().getShardId().equals(inChild.getProvider().getShardId())));
                assertTrue(rest.stream().noneMatch(m -> m.getProvider().getShardId().equals(parent)));
                assertTrue(!rest.isEmpty(), "the sibling is read");
            }

            // a head consumer reads only the open shards
            try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorHead())) {
                assertNull(consumer.receive(500, TimeUnit.MILLISECONDS));
                publishRound(topic, 3);
                assertEquals(ids(drain(consumer)), expected(3, 3));
            }

            // a cursor of a message cannot be used in another lineage
            String other = newTopic();
            publishRound(client.topicOf(other), 0);
            MessiShard otherShard = client.topicOf(other).shardOf(client.topicOf(other).firstShard());
            split(kinesis, "messi-" + other, otherShard.id());
            MessiCursor foreign = otherShard.cursorOfCheckpoint(
                    "{\"shard\":\"" + parent + "\",\"positions\":{\"shardId-000000000009\":\"oldest\"}}");
            assertThrows(MessiNotCompatibleCursorException.class, () -> otherShard.streamingConsumer(foreign));
        }
    }

    @Test
    public void thatAMergeIsFollowedByItsFirstParentOnly() throws Exception {
        String name = newTopic();
        try (MessiClient client = KinesisUnderTest.create(Map.of("stream.shardcount", "2"));
             KinesisClient kinesis = KinesisUnderTest.kinesisClient()) {
            MessiTopic topic = client.topicOf(name);
            publishRound(topic, 0);
            List<String> lineages = topic.shards();
            assertEquals(lineages.size(), 2);
            merge(kinesis, "messi-" + name, lineages.get(0), lineages.get(1));
            publishRound(topic, 1);

            List<MessiMessage> received = new ArrayList<>();
            String endOfSecond;
            for (String lineage : lineages) {
                MessiShard shard = topic.shardOf(lineage);
                try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
                    received.addAll(drain(consumer));
                    endOfSecond = consumer.currentPosition().checkpoint();
                }
                if (lineage.equals(lineages.get(1))) {
                    assertTrue(endOfSecond.contains("\"positions\":{}"), "the lineage has ended: " + endOfSecond);
                    try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOfCheckpoint(endOfSecond))) {
                        assertNull(consumer.receive(500, TimeUnit.MILLISECONDS));
                    }
                }
            }
            assertEquals(ids(received), expected(0, 1));
        }
    }
}
