package no.cantara.messi.tck;

import com.google.protobuf.ByteString;
import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiCursor;
import no.cantara.messi.api.MessiNoSuchExternalIdException;
import no.cantara.messi.api.MessiNotCompatibleCursorException;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.api.MessiTimestampUtils;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.protos.MessiOrdering;
import no.cantara.messi.protos.MessiProvider;
import no.cantara.messi.protos.MessiSource;
import org.testng.annotations.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

public abstract class MessiStreamingTck extends AbstractMessiTck {

    private static ULID.Value ulidOf(MessiMessage message) {
        return MessiULIDUtils.toUlid(message.getUlid());
    }

    private MessiStreamingConsumer fromOldest() {
        return shard.streamingConsumer(shard.cursorAtTrimHorizon());
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatAllFieldsOfAMessageSurvive() throws Exception {
        ULID.Value given = new ULID().nextValue();
        MessiProvider origin = MessiProvider.newBuilder()
                .setTechnology("JUNIT")
                .setPublishedTimestamp(123)
                .setShardId("shardId123")
                .setSequenceNumber("three")
                .build();
        MessiMessage published = MessiMessage.newBuilder()
                .setUlid(MessiULIDUtils.toMessiUlid(given))
                .setExternalId("a/b c:æ")
                .setPartitionKey("pk")
                .setOrdering(MessiOrdering.newBuilder().setGroup("og1").setSequenceNumber(3).build())
                .setTimestamp(MessiTimestampUtils.toTimestamp(Instant.parse("2021-12-09T11:59:18.052Z")))
                .setSource(MessiSource.newBuilder().setClientSourceId("client-source-id-123").build())
                .setFirstProvider(origin)
                .putAttributes("key1", "value1")
                .putAttributes("some other key", "some other value")
                .putData("payload1", ByteString.copyFromUtf8("p1"))
                .putData("payload2", ByteString.copyFrom(new byte[]{0, 1, 2, -1}))
                .putData("empty", ByteString.EMPTY)
                .build();
        publish(published);
        try (MessiStreamingConsumer consumer = fromOldest()) {
            MessiMessage message = receive(consumer);
            assertEquals(ulidOf(message), given);
            assertEquals(message.getExternalId(), published.getExternalId());
            assertEquals(message.getPartitionKey(), "pk");
            assertEquals(message.getOrdering(), published.getOrdering());
            assertEquals(message.getTimestamp(), published.getTimestamp());
            assertEquals(message.getSource(), published.getSource());
            assertEquals(message.getFirstProvider(), origin);
            assertEquals(message.getAttributesMap(), published.getAttributesMap());
            assertEquals(message.getDataMap(), published.getDataMap());
            assertNotEquals(message.getProvider().getTechnology(), "");
            assertNotEquals(message.getProvider().getTechnology(), "JUNIT");
            assertTrue(message.getProvider().getPublishedTimestamp() > 123);
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatAMessageWithoutFirstProviderGetsOne() throws Exception {
        publish("a");
        try (MessiStreamingConsumer consumer = fromOldest()) {
            MessiMessage message = receive(consumer);
            assertTrue(message.hasFirstProvider());
            assertEquals(message.getFirstProvider().getTechnology(), message.getProvider().getTechnology());
            assertNull(receiveNothing(consumer));
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatGeneratedUlidsIncreaseAcrossProducers() throws Exception {
        try (MessiProducer one = topic.producer(); MessiProducer two = topic.producer()) {
            one.publish(messages("a", "b"));
            two.publish(messages("c"));
            one.publish(messages("d"));
        }
        publish("e");
        try (MessiStreamingConsumer consumer = fromOldest()) {
            List<MessiMessage> received = receive(consumer, 5);
            assertEquals(externalIds(received), List.of("a", "b", "c", "d", "e"));
            for (int i = 1; i < received.size(); i++) {
                assertTrue(ulidOf(received.get(i)).compareTo(ulidOf(received.get(i - 1))) > 0, "ulids must increase");
            }
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatAGeneratedUlidFollowsAGivenOne() throws Exception {
        ULID.Value given = MessiULIDUtils.beginningOf(System.currentTimeMillis() + 5_000);
        publish(message("given").toBuilder().setUlid(MessiULIDUtils.toMessiUlid(given)).build(), message("generated"));
        try (MessiStreamingConsumer consumer = fromOldest()) {
            List<MessiMessage> received = receive(consumer, 2);
            assertEquals(ulidOf(received.get(0)), given);
            assertTrue(ulidOf(received.get(1)).compareTo(given) > 0);
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatAWaitingConsumerReceivesWhatIsPublished() throws Exception {
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorHead())) {
            assertNull(receiveNothing(consumer));
            publish("a", "b", "c");
            assertEquals(externalIds(receive(consumer, 3)), List.of("a", "b", "c"));
            assertNull(receiveNothing(consumer));
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatReceiveAsyncDeliversInOrder() throws Exception {
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorHead())) {
            CompletableFuture<List<MessiMessage>> future = collect(consumer, "c", new ArrayList<>());
            publish("a", "b", "c");
            assertEquals(externalIds(future.get(patience().toMillis(), TimeUnit.MILLISECONDS)), List.of("a", "b", "c"));
        }
    }

    private CompletableFuture<List<MessiMessage>> collect(MessiStreamingConsumer consumer, String last, List<MessiMessage> into) {
        return consumer.receiveAsync().thenCompose(message -> {
            into.add(message);
            return last.equals(message.getExternalId())
                    ? CompletableFuture.completedFuture(into)
                    : collect(consumer, last, into);
        });
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatACancelledReceiveAsyncLosesNothing() throws Exception {
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorHead())) {
            consumer.receiveAsync().cancel(true);
            publish("a", "b");
            assertEquals(externalIds(receive(consumer, 2)), List.of("a", "b"));
        }
    }

    /**
     * The cancel comes while the receive is under way, so a message may already be on its way to the abandoned future.
     */
    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatAReceiveRightAfterACancelledOneSeesTheSameMessage() throws Exception {
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorHead());
             MessiProducer producer = topic.producer()) {
            for (int i = 0; i < 10; i++) {
                CompletableFuture<?> abandoned = consumer.receiveAsync();
                Thread.sleep(i * 13L); // cancel at different places in the receive
                abandoned.cancel(true);
                producer.publish(messages("a" + i, "b" + i));
                assertEquals(externalIds(receive(consumer, 2)), List.of("a" + i, "b" + i), "round " + i);
            }
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatEveryConsumerReadsTheWholeStream() throws Exception {
        publish("a", "b", "c");
        try (MessiStreamingConsumer one = fromOldest(); MessiStreamingConsumer two = fromOldest()) {
            assertEquals(externalIds(receive(one, 3)), List.of("a", "b", "c"));
            assertEquals(externalIds(receive(two, 3)), List.of("a", "b", "c"));
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatTopicsAreIsolated() throws Exception {
        publish("mine");
        String otherName = newTopicName();
        try (MessiProducer producer = client.topicOf(otherName).producer()) {
            producer.publish(message("theirs"));
        }
        try (MessiStreamingConsumer consumer = fromOldest()) {
            assertEquals(receive(consumer).getExternalId(), "mine");
            assertNull(receiveNothing(consumer));
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatManyMessagesAndLargeOnesArriveInOrder() throws Exception {
        List<String> ids = new ArrayList<>();
        try (MessiProducer producer = topic.producer()) {
            List<MessiMessage> batch = new ArrayList<>();
            for (int i = 0; i < 25; i++) {
                ids.add("m" + i);
                batch.add(message("m" + i));
            }
            producer.publish(batch);
            ids.add("large");
            producer.publish(message("large").toBuilder().putData("blob", ByteString.copyFrom(new byte[150_000])).build());
        }
        try (MessiStreamingConsumer consumer = fromOldest()) {
            List<MessiMessage> received = receive(consumer, ids.size());
            assertEquals(externalIds(received), ids);
            assertEquals(received.get(25).getDataOrThrow("blob").size(), 150_000);
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatPublishAsyncKeepsCallOrder() throws Exception {
        List<String> ids = new ArrayList<>();
        try (MessiProducer producer = topic.producer()) {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                ids.add("m" + i);
                futures.add(producer.publishAsync(message("m" + i)));
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(patience().toMillis(), TimeUnit.MILLISECONDS);
        }
        try (MessiStreamingConsumer consumer = fromOldest()) {
            assertEquals(externalIds(receive(consumer, ids.size())), ids);
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatPublishDoesNotOvertakePublishAsync() throws Exception {
        List<String> ids = new ArrayList<>();
        try (MessiProducer producer = topic.producer()) {
            for (int i = 0; i < 20; i++) {
                ids.add("async" + i);
                producer.publishAsync(message("async" + i));
            }
            ids.add("sync");
            producer.publish(message("sync"));
        }
        try (MessiStreamingConsumer consumer = fromOldest()) {
            assertEquals(externalIds(receive(consumer, ids.size())), ids);
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatClosingAProducerFinishesWhatPublishAsyncAccepted() throws Exception {
        List<String> ids = new ArrayList<>();
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        try (MessiProducer producer = topic.producer()) {
            for (int i = 0; i < 20; i++) {
                ids.add("m" + i);
                futures.add(producer.publishAsync(message("m" + i)));
            }
        }
        for (CompletableFuture<Void> future : futures) {
            assertTrue(future.isDone() && !future.isCompletedExceptionally(), "published when close returned");
        }
        try (MessiStreamingConsumer consumer = fromOldest()) {
            assertEquals(externalIds(receive(consumer, ids.size())), ids);
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatARefusedCallStoresNothing() throws Exception {
        MessiMessage future = message("future").toBuilder()
                .setUlid(no.cantara.messi.api.MessiULIDUtils.toMessiUlid(
                        no.cantara.messi.api.MessiULIDUtils.beginningOf(System.currentTimeMillis() + 3_600_000)))
                .build();
        try (MessiProducer producer = topic.producer()) {
            assertThrows(IllegalArgumentException.class, () -> producer.publish(message("good"), future));
            producer.publish(message("after"));
        }
        try (MessiStreamingConsumer consumer = fromOldest()) {
            assertEquals(externalIds(receive(consumer, 1)), List.of("after"));
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatReceiveKeepsItsTimeoutBesideAPendingReceiveAsync() throws Exception {
        try (MessiStreamingConsumer consumer = fromOldest()) {
            consumer.receiveAsync();
            long start = System.nanoTime();
            assertNull(receiveNothing(consumer));
            assertTrue(System.nanoTime() - start < patience().toNanos() / 2, "receive did not keep its timeout");
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatConcurrentPublishingLosesNothing() throws Exception {
        int threads = 4;
        int each = 25;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try (MessiProducer producer = topic.producer()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int thread = t;
                futures.add(executor.submit(() -> {
                    for (int i = 0; i < each; i++) {
                        producer.publish(message(thread + "-" + i));
                    }
                }));
            }
            for (Future<?> future : futures) {
                future.get(patience().toMillis() * 6, TimeUnit.MILLISECONDS);
            }
        } finally {
            executor.shutdownNow();
        }
        try (MessiStreamingConsumer consumer = fromOldest()) {
            List<MessiMessage> received = receive(consumer, threads * each);
            Map<String, Integer> next = new HashMap<>();
            Set<ULID.Value> ulids = new HashSet<>();
            for (MessiMessage message : received) {
                String[] parts = message.getExternalId().split("-");
                assertEquals(Integer.parseInt(parts[1]), (int) next.getOrDefault(parts[0], 0), "order of one thread");
                next.put(parts[0], Integer.parseInt(parts[1]) + 1);
                assertTrue(ulids.add(ulidOf(message)), "ulids must be unique");
            }
            assertNull(receiveNothing(consumer));
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatCursorsAtAndAfterAMessageWork() throws Exception {
        publish("a", "b", "c");
        MessiMessage b;
        try (MessiStreamingConsumer consumer = fromOldest()) {
            b = receive(consumer, 2).get(1);
        }
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAt(b))) {
            assertEquals(externalIds(receive(consumer, 2)), List.of("b", "c"));
        }
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAfter(b))) {
            assertEquals(receive(consumer).getExternalId(), "c");
            assertNull(receiveNothing(consumer));
        }
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOf().ulid(ulidOf(b)).inclusive(true).build())) {
            assertEquals(receive(consumer).getExternalId(), "b");
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatCheckpointsResume() throws Exception {
        publish("a", "b", "c", "d");
        String at;
        String after;
        String position;
        try (MessiStreamingConsumer consumer = fromOldest()) {
            MessiMessage b = receive(consumer, 2).get(1);
            at = shard.cursorAt(b).checkpoint();
            after = shard.cursorAfter(b).checkpoint();
            position = consumer.currentPosition().checkpoint();
        }
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOfCheckpoint(at))) {
            assertEquals(externalIds(receive(consumer, 3)), List.of("b", "c", "d"));
        }
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOf().checkpoint(after).build())) {
            assertEquals(externalIds(receive(consumer, 2)), List.of("c", "d"));
        }
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOfCheckpoint(position))) {
            assertEquals(externalIds(receive(consumer, 2)), List.of("c", "d"));
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatThePositionBeforeTheFirstReceiveResumes() throws Exception {
        String emptyPosition;
        try (MessiStreamingConsumer consumer = fromOldest()) {
            emptyPosition = consumer.currentPosition().checkpoint();
        }
        publish("a", "b");
        String headPosition;
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorHead())) {
            headPosition = consumer.currentPosition().checkpoint();
        }
        publish("c");
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOfCheckpoint(emptyPosition))) {
            assertEquals(externalIds(receive(consumer, 3)), List.of("a", "b", "c"));
        }
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOfCheckpoint(headPosition))) {
            assertEquals(receive(consumer).getExternalId(), "c");
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS})
    public void thatAnInvalidCheckpointIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> shard.cursorOfCheckpoint("not a checkpoint"));
    }

    @Test
    @Requires({Capability.STREAMING})
    public void thatACursorOfAnotherProviderIsRefused() {
        MessiCursor foreign = new MessiCursor() {
            @Override
            public String checkpoint() {
                return "foreign";
            }

            @Override
            public int compareTo(MessiCursor o) {
                return 0;
            }
        };
        if (has(Capability.RETAINS)) {
            assertThrows(MessiNotCompatibleCursorException.class, () -> shard.streamingConsumer(foreign));
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS, Capability.LAST_MESSAGE})
    public void thatTheLastMessageIsFound() throws Exception {
        assertNull(shard.lastMessage());
        assertNull(shard.cursorAtLastMessage());
        MessiCursor beginning = shard.cursorAfterLastMessage();
        publish("a", "b");
        publish("c");
        assertEquals(shard.lastMessage().getExternalId(), "c");
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(beginning)) {
            assertEquals(receive(consumer).getExternalId(), "a");
        }
        MessiCursor atLast = shard.cursorAtLastMessage();
        MessiCursor afterLast = shard.cursorAfterLastMessage();
        publish("d");
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(atLast)) {
            assertEquals(externalIds(receive(consumer, 2)), List.of("c", "d"));
        }
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(afterLast)) {
            assertEquals(receive(consumer).getExternalId(), "d");
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS, Capability.CURSOR_COMPARE})
    public void thatCursorsCanBeCompared() throws Exception {
        publish("a", "b", "c");
        try (MessiStreamingConsumer consumer = fromOldest()) {
            List<MessiMessage> received = receive(consumer, 3);
            MessiCursor atA = shard.cursorAt(received.get(0));
            MessiCursor afterA = shard.cursorAfter(received.get(0));
            MessiCursor atB = shard.cursorAt(received.get(1));
            assertTrue(atA.isSame(shard.cursorAt(received.get(0))));
            assertTrue(atA.isBefore(afterA));
            assertTrue(atB.isAfter(atA));
            assertTrue(atB.isAfter(afterA));
            assertTrue(shard.cursorAt(received.get(2)).isAfter(atB));
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS, Capability.EXTERNAL_ID_CURSOR})
    public void thatAnExternalIdCursorFindsItsMessage() throws Exception {
        publish("a", "b");
        publish("c", "d");
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOf()
                .externalId("b", Instant.now(), Duration.ofMinutes(1)).inclusive(true).build())) {
            assertEquals(externalIds(receive(consumer, 2)), List.of("b", "c"));
        }
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOf()
                .externalId("c", Instant.now(), Duration.ofMinutes(1)).build())) {
            assertEquals(receive(consumer).getExternalId(), "d");
            assertNull(receiveNothing(consumer));
        }
        assertThrows(MessiNoSuchExternalIdException.class, () -> shard.streamingConsumer(shard.cursorOf()
                .externalId("zz", Instant.now(), Duration.ofMinutes(1)).build()));
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS, Capability.SEEK})
    public void thatSeekMovesByTime() throws Exception {
        publish("a", "b");
        Thread.sleep(20);
        long between = System.currentTimeMillis();
        Thread.sleep(20);
        publish("c", "d");
        try (MessiStreamingConsumer consumer = fromOldest()) {
            consumer.seek(between);
            assertEquals(externalIds(receive(consumer, 2)), List.of("c", "d"));
            consumer.seek(0);
            assertEquals(receive(consumer).getExternalId(), "a");
            consumer.seek(System.currentTimeMillis() + 60_000);
            assertNull(receiveNothing(consumer));
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS, Capability.PROVIDER_TIME_CURSOR})
    public void thatAProviderTimeCursorMovesByTime() throws Exception {
        publish("a");
        Thread.sleep(1_100);
        Instant between = Instant.now();
        Thread.sleep(1_100);
        publish("b");
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOf().providerTimestamp(between).inclusive(true).build())) {
            assertEquals(receive(consumer).getExternalId(), "b");
        }
    }

    @Test
    @Requires({Capability.STREAMING, Capability.RETAINS, Capability.PROVIDER_SEQUENCE_CURSOR})
    public void thatAProviderSequenceCursorFindsItsMessage() throws Exception {
        publish("a", "b");
        publish("c");
        String sequenceOfB;
        try (MessiStreamingConsumer consumer = fromOldest()) {
            sequenceOfB = receive(consumer, 2).get(1).getProvider().getSequenceNumber();
        }
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOf().providerSequenceNumber(sequenceOfB).inclusive(true).build())) {
            assertEquals(externalIds(receive(consumer, 2)), List.of("b", "c"));
        }
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOf().providerSequenceNumber(sequenceOfB).build())) {
            assertEquals(receive(consumer).getExternalId(), "c");
        }
        assertNotNull(sequenceOfB);
    }
}
