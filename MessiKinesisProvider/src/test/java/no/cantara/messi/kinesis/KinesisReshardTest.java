package no.cantara.messi.kinesis;

import no.cantara.messi.spi.MessiShardRouter;
import no.cantara.messi.api.MessiULIDUtils;
import de.huxhorn.sulky.ulid.ULID;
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
import java.time.Duration;
import java.time.Instant;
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
 * A stream that is split and merged while it is used. The shards of Messi stay the same.
 */
public class KinesisReshardTest {

    private static final int KEYS = 8;

    private static String kinesisShardOf(MessiMessage message) {
        return KinesisSequenceNumber.parse(message.getProvider().getSequenceNumber()).kinesisShardId();
    }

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

    /**
     * A partition key whose records go to the lower or the upper half of the hash keys of a topic with one shard.
     */
    private static String keyOfHalf(boolean upper) {
        BigInteger middle = BigInteger.ONE.shiftLeft(127);
        for (int i = 0; ; i++) {
            String key = "half" + i;
            if (new KinesisSlice(0, 1).hashKey(key).compareTo(middle) >= 0 == upper) {
                return key;
            }
        }
    }

    private static MessiMessage message(String externalId, String partitionKey) {
        return MessiMessage.newBuilder().setPartitionKey(partitionKey).setExternalId(externalId).build();
    }

    private static List<MessiMessage> drain(MessiShard shard, MessiCursor cursor) throws InterruptedException {
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(cursor)) {
            return drain(consumer);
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
                split(kinesis, "messi-" + name, shards(kinesis, "messi-" + name).get(0).shardId());
                publishRound(topic, 2);
                publishRound(topic, 3);
                received.addAll(drain(consumer));
                publishRound(topic, 4);
                received.addAll(drain(consumer));
            }
            assertEquals(ids(received), expected(0, 4));
            assertOrderPerKey(received);
            assertEquals(received.stream().map(KinesisReshardTest::kinesisShardOf).distinct().count(), 3, "parent and two children");
            assertEquals(topic.shards(), List.of("0"), "the shards of Messi stay as they are");
        }
    }

    @Test
    public void thatCheckpointsAndCursorsHoldAcrossASplit() throws Exception {
        String name = newTopic();
        try (MessiClient client = KinesisUnderTest.create(); KinesisClient kinesis = KinesisUnderTest.kinesisClient()) {
            MessiTopic topic = client.topicOf(name);
            publishRound(topic, 0);
            String parent = shards(kinesis, "messi-" + name).get(0).shardId();
            MessiShard shard = topic.shardOf("0");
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
            received.addAll(drain(shard, shard.cursorOfCheckpoint(checkpoint)));
            assertEquals(ids(received), expected(0, 2), "no loss and no repeats: " + checkpoint);
            assertOrderPerKey(received);

            // a cursor at a message of one child: everything published after it, in both children
            MessiMessage inRound1 = received.stream().filter(m -> m.getExternalId().endsWith("-1")).findFirst().orElseThrow();
            List<MessiMessage> rest = drain(shard, shard.cursorOfCheckpoint(shard.cursorAfter(inRound1).checkpoint()));
            assertTrue(ids(rest).containsAll(expected(2, 2)), ids(rest).toString());
            assertTrue(!ids(rest).contains(inRound1.getExternalId()));
            assertTrue(rest.stream().noneMatch(m -> kinesisShardOf(m).equals(parent)));
            assertOrderPerKey(rest);

            // a head consumer reads only the open shards
            try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorHead())) {
                assertNull(consumer.receive(500, TimeUnit.MILLISECONDS));
                publishRound(topic, 3);
                assertEquals(ids(drain(consumer)), expected(3, 3));
            }

            // a shard the stream never had
            MessiCursor foreign = shard.cursorOfCheckpoint(
                    "{\"shard\":\"0\",\"positions\":{\"shardId-000000000009\":\"oldest\"}}");
            assertThrows(MessiNotCompatibleCursorException.class, () -> shard.streamingConsumer(foreign));
        }
    }

    @Test
    public void thatUlidAndExternalIdCursorsLoseNothingBesideTheirKinesisShard() throws Exception {
        String name = newTopic();
        try (MessiClient client = KinesisUnderTest.create(); KinesisClient kinesis = KinesisUnderTest.kinesisClient()) {
            MessiTopic topic = client.topicOf(name);
            MessiShard shard = topic.shardOf("0");
            String low = keyOfHalf(false);
            String high = keyOfHalf(true);
            try (MessiProducer producer = topic.producer()) {
                producer.publish(message("before-low", low), message("before-high", high));
                split(kinesis, "messi-" + name, shards(kinesis, "messi-" + name).get(0).shardId());
                producer.publish(message("target", high));
                Thread.sleep(20);
                for (int i = 0; i < 5; i++) {
                    producer.publish(message("low" + i, low));
                }
                producer.publish(message("last", high));
            }
            MessiMessage target = drain(shard, shard.cursorAtTrimHorizon()).stream()
                    .filter(m -> m.getExternalId().equals("target")).findFirst().orElseThrow();
            List<String> after = List.of("last", "low0", "low1", "low2", "low3", "low4");
            ULID.Value ulid = MessiULIDUtils.toUlid(target.getUlid());
            assertEquals(ids(drain(shard, shard.cursorOf().ulid(ulid).build())), after);
            assertEquals(ids(drain(shard, shard.cursorOf().externalId("target", Instant.now(), Duration.ofMinutes(1)).build())), after);
            List<String> from = ids(drain(shard, shard.cursorOf().ulid(ulid).inclusive(true).build()));
            assertTrue(from.contains("target") && from.containsAll(after) && from.size() == after.size() + 1, from.toString());
        }
    }

    @Test
    public void thatAMergeWaitsForBothItsParents() throws Exception {
        String name = newTopic();
        try (MessiClient client = KinesisUnderTest.create(Map.of("publish.order", "batched"));
             KinesisClient kinesis = KinesisUnderTest.kinesisClient()) {
            MessiTopic topic = client.topicOf(name);
            MessiShard shard = topic.shardOf("0");
            String stream = "messi-" + name;
            split(kinesis, stream, shards(kinesis, stream).get(0).shardId());
            String low = keyOfHalf(false);
            String high = keyOfHalf(true);
            List<String> children = shards(kinesis, stream).stream()
                    .filter(s -> s.sequenceNumberRange().endingSequenceNumber() == null)
                    .map(Shard::shardId).sorted().toList();
            // more than one request's worth in each, so that one parent is done long before the other
            try (MessiProducer producer = topic.producer()) {
                producer.publish(message("low-0", low), message("high-0", high));
                List<MessiMessage> many = new ArrayList<>();
                for (int i = 1; i <= 2_500; i++) {
                    many.add(message("high-" + i, high));
                }
                producer.publish(many);
                merge(kinesis, stream, children.get(0), children.get(1));
                producer.publish(message("high-9999", high), message("low-9999", low));
            }
            List<MessiMessage> received = drain(shard, shard.cursorAtTrimHorizon());
            assertEquals(received.size(), 2_504);
            assertOrderPerKey(received);

            // and so does a consumer that resumes between the two
            List<MessiMessage> inParts = new ArrayList<>();
            String checkpoint;
            try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
                for (int i = 0; i < 100; i++) {
                    inParts.add(consumer.receive(10, TimeUnit.SECONDS));
                }
                checkpoint = consumer.currentPosition().checkpoint();
            }
            inParts.addAll(drain(shard, shard.cursorOfCheckpoint(checkpoint)));
            assertEquals(inParts.size(), 2_504, checkpoint);
            assertOrderPerKey(inParts);
        }
    }

    @Test
    public void thatKinesisShardsMergedAcrossMessiShardsAreSharedBetweenThem() throws Exception {
        String name = newTopic();
        try (MessiClient client = KinesisUnderTest.create(Map.of("stream.shardcount", "2"));
             KinesisClient kinesis = KinesisUnderTest.kinesisClient()) {
            MessiTopic topic = client.topicOf(name);
            publishRound(topic, 0);
            assertEquals(topic.shards(), List.of("0", "1"));
            List<Shard> before = shards(kinesis, "messi-" + name);
            merge(kinesis, "messi-" + name, before.get(0).shardId(), before.get(1).shardId());
            publishRound(topic, 1);
            assertEquals(topic.shards(), List.of("0", "1"));

            List<MessiMessage> received = new ArrayList<>();
            for (String shardId : topic.shards()) {
                MessiShard shard = topic.shardOf(shardId);
                String checkpoint;
                try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
                    List<MessiMessage> ofShard = drain(consumer);
                    assertTrue(ofShard.stream().allMatch(m ->
                            MessiShardRouter.shardIndexOf(m.getPartitionKey(), 2) == Integer.parseInt(shardId)));
                    assertOrderPerKey(ofShard);
                    received.addAll(ofShard);
                    checkpoint = consumer.currentPosition().checkpoint();
                }
                assertTrue(drain(shard, shard.cursorOfCheckpoint(checkpoint)).isEmpty(), checkpoint);
            }
            assertEquals(ids(received), expected(0, 1));
        }
    }
}
