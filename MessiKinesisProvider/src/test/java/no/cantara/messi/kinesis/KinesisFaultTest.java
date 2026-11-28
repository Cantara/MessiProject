package no.cantara.messi.kinesis;

import no.cantara.messi.api.MessiNoSuchExternalIdException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import software.amazon.awssdk.services.kinesis.model.StreamStatus;
import software.amazon.awssdk.services.kinesis.model.ListShardsResponse;
import software.amazon.awssdk.services.kinesis.model.ListShardsRequest;
import software.amazon.awssdk.services.kinesis.model.InvalidArgumentException;
import software.amazon.awssdk.services.kinesis.model.GetShardIteratorRequest;
import no.cantara.messi.api.MessiCursor;
import no.cantara.messi.api.MessiULIDUtils;
import de.huxhorn.sulky.ulid.ULID;
import java.util.stream.Stream;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Set;
import java.time.Instant;
import java.math.BigInteger;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiPartialPublishException;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiShard;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.api.MessiTopic;
import no.cantara.messi.protos.MessiMessage;
import org.testng.annotations.Test;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.model.ExpiredIteratorException;
import software.amazon.awssdk.services.kinesis.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.kinesis.model.PutRecordsRequest;
import software.amazon.awssdk.services.kinesis.model.PutRecordsRequestEntry;
import software.amazon.awssdk.services.kinesis.model.PutRecordsResponse;
import software.amazon.awssdk.services.kinesis.model.PutRecordsResultEntry;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.expectThrows;

/**
 * Limits, records of others, and failures that an emulator does not produce, injected between the provider and the
 * emulator.
 */
public class KinesisFaultTest {

    /**
     * A real client behind a layer that can fail calls.
     */
    private static final class Faults {
        final KinesisClient real = KinesisUnderTest.kinesisClient();
        final AtomicInteger expireNext = new AtomicInteger();
        final AtomicInteger throttleNextReads = new AtomicInteger();
        final AtomicInteger throttleNextIterators = new AtomicInteger();
        final Set<String> expired = ConcurrentHashMap.newKeySet(); // shards that ListShards no longer lists
        volatile boolean clockAhead; // refuse times of the last two seconds as being ahead of Kinesis
        final List<List<String>> puts = new ArrayList<>();
        volatile BiPredicate<Integer, String> refusePut = (call, externalId) -> false;

        KinesisClient client() {
            InvocationHandler handler = (proxy, method, arguments) -> {
                if (method.isDefault() && arguments != null && arguments.length == 1
                        && arguments[0] instanceof java.util.function.Consumer) {
                    return InvocationHandler.invokeDefault(proxy, method, arguments);
                }
                if (method.getName().equals("getRecords")) {
                    if (expireNext.getAndDecrement() > 0) {
                        throw ExpiredIteratorException.builder().message("injected").build();
                    }
                    if (throttleNextReads.getAndDecrement() > 0) {
                        throw ProvisionedThroughputExceededException.builder().message("injected").build();
                    }
                }
                if (method.getName().equals("getShardIterator")) {
                    GetShardIteratorRequest request = (GetShardIteratorRequest) arguments[0];
                    if (throttleNextIterators.getAndDecrement() > 0) {
                        throw ProvisionedThroughputExceededException.builder().message("injected").build();
                    }
                    if (clockAhead && request.timestamp() != null && request.timestamp().isAfter(Instant.now().minusSeconds(2))) {
                        throw InvalidArgumentException.builder().message("injected: in the future").build();
                    }
                }
                if (method.getName().equals("listShards") && !expired.isEmpty()) {
                    ListShardsResponse response = real.listShards((ListShardsRequest) arguments[0]);
                    return response.toBuilder()
                            .shards(response.shards().stream().filter(s -> !expired.contains(s.shardId())).toList())
                            .build();
                }
                if (method.getName().equals("putRecords")) {
                    return put((PutRecordsRequest) arguments[0]);
                }
                try {
                    return method.invoke(real, arguments);
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            };
            return (KinesisClient) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{KinesisClient.class}, handler);
        }

        private PutRecordsResponse put(PutRecordsRequest request) throws Exception {
            List<String> ids = new ArrayList<>();
            for (PutRecordsRequestEntry entry : request.records()) {
                ids.add(MessiMessage.parseFrom(entry.data().asByteArray()).getExternalId());
            }
            puts.add(ids);
            int call = puts.size();
            List<PutRecordsRequestEntry> taken = new ArrayList<>();
            for (int i = 0; i < ids.size(); i++) {
                if (!refusePut.test(call, ids.get(i))) {
                    taken.add(request.records().get(i));
                }
            }
            List<PutRecordsResultEntry> stored = taken.isEmpty() ? List.of()
                    : real.putRecords(request.toBuilder().records(taken).build()).records();
            List<PutRecordsResultEntry> results = new ArrayList<>();
            int next = 0;
            for (String id : ids) {
                results.add(refusePut.test(call, id)
                        ? PutRecordsResultEntry.builder().errorCode("ProvisionedThroughputExceededException").errorMessage("injected").build()
                        : stored.get(next++));
            }
            return PutRecordsResponse.builder().records(results).build();
        }
    }

    private static String newTopic() {
        return "fault-" + UUID.randomUUID().toString().substring(0, 13);
    }

    private static KinesisMessiClient client(Faults faults) {
        return new KinesisMessiClient(faults.client(),
                KinesisMessiSettings.of(KinesisUnderTest.configuration(Map.of("publish.attempts", "3", "publish.backoff.ms", "1"))));
    }

    private static MessiMessage message(String externalId, String partitionKey) {
        MessiMessage.Builder builder = MessiMessage.newBuilder().setExternalId(externalId);
        return partitionKey == null ? builder.build() : builder.setPartitionKey(partitionKey).build();
    }

    private static List<String> readAll(MessiTopic topic) throws InterruptedException {
        MessiShard shard = topic.shardOf(topic.firstShard());
        List<String> ids = new ArrayList<>();
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
            MessiMessage message;
            while ((message = consumer.receive(2, TimeUnit.SECONDS)) != null) {
                ids.add(message.getExternalId());
            }
        }
        return ids;
    }

    @Test
    public void thatARefusedRecordCannotBeOvertakenByItsKey() throws Exception {
        Faults faults = new Faults();
        faults.refusePut = (call, id) -> call == 1 && id.equals("a1");
        try (KinesisMessiClient client = client(faults)) {
            MessiTopic topic = client.topicOf(newTopic());
            try (MessiProducer producer = topic.producer()) {
                producer.publish(message("a1", "a"), message("b1", "b"), message("a2", "a"), message("a3", "a"));
            }
            assertEquals(faults.puts, List.of(List.of("a1", "b1"), List.of("a1"), List.of("a2"), List.of("a3")));
            assertEquals(readAll(topic), List.of("b1", "a1", "a2", "a3"));
        }
    }

    @Test
    public void thatAttemptsEndAndTheCallerLearnsWhatWasPublished() throws Exception {
        Faults faults = new Faults();
        faults.refusePut = (call, id) -> id.equals("b1");
        try (KinesisMessiClient client = client(faults)) {
            MessiTopic topic = client.topicOf(newTopic());
            try (MessiProducer producer = topic.producer()) {
                MessiPartialPublishException e = expectThrows(MessiPartialPublishException.class,
                        () -> producer.publish(message("a1", "a"), message("b1", "b"), message("a2", "a")));
                assertEquals(e.published().stream().map(MessiMessage::getExternalId).toList(), List.of("a1"));
                assertEquals(e.unpublished().stream().map(MessiMessage::getExternalId).toList(), List.of("b1", "a2"));
                MessiException nothing = expectThrows(MessiException.class, () -> producer.publish(message("b1", "b")));
                assertEquals(nothing.getClass(), MessiException.class);
            }
            assertEquals(faults.puts.size(), 3 + 3);
            assertEquals(readAll(topic), List.of("a1"));
        }
    }

    @Test
    public void thatManyMessagesAreSplitIntoRequests() throws Exception {
        Faults faults = new Faults();
        try (KinesisMessiClient client = client(faults)) {
            MessiTopic topic = client.topicOf(newTopic());
            MessiMessage[] messages = new MessiMessage[1_200];
            for (int i = 0; i < messages.length; i++) {
                messages[i] = message("m" + i, "key" + i);
            }
            try (MessiProducer producer = topic.producer()) {
                producer.publish(messages);
                assertEquals(faults.puts.stream().map(List::size).toList(), List.of(500, 500, 200));
                faults.puts.clear();
                String large = "x".repeat(900_000);
                MessiMessage[] big = new MessiMessage[8];
                for (int i = 0; i < big.length; i++) {
                    big[i] = message(large + i, "key" + i);
                }
                producer.publish(big);
                assertEquals(faults.puts.stream().map(List::size).toList(), List.of(5, 3), "at most 5 MiB each");
                expectThrows(IllegalArgumentException.class,
                        () -> producer.publish(message("ok", "k"), message("x".repeat(1_100_000), "k")));
                expectThrows(IllegalArgumentException.class, () -> producer.publish(message("ok", "k".repeat(257))));
                assertEquals(faults.puts.size(), 2, "nothing of a refused call is sent");
            }
        }
    }

    @Test
    public void thatAnExpiredIteratorAndThrottlingAreRecoveredFrom() throws Exception {
        Faults faults = new Faults();
        try (KinesisMessiClient client = client(faults)) {
            MessiTopic topic = client.topicOf(newTopic());
            MessiShard shard = topic.shardOf(topic.firstShard());
            try (MessiProducer producer = topic.producer();
                 MessiStreamingConsumer head = shard.streamingConsumer(shard.cursorHead())) {
                faults.expireNext.set(1); // before anything was read
                producer.publish(message("a", null), message("b", null));
                assertEquals(head.receive(10, TimeUnit.SECONDS).getExternalId(), "a");
                assertEquals(head.receive(10, TimeUnit.SECONDS).getExternalId(), "b");
                faults.expireNext.set(2); // after
                faults.throttleNextReads.set(2);
                producer.publish(message("c", null));
                assertEquals(head.receive(10, TimeUnit.SECONDS).getExternalId(), "c");
                assertNull(head.receive(1, TimeUnit.SECONDS), "nothing twice");
            }
        }
    }

    @Test
    public void thatRecordsOfOthersAreSkippedAndCounted() throws Exception {
        try (MessiClient client = KinesisUnderTest.create(); KinesisClient kinesis = KinesisUnderTest.kinesisClient()) {
            String name = newTopic();
            MessiTopic topic = client.topicOf(name);
            MessiShard shard = topic.shardOf(topic.firstShard());
            for (String foreign : new String[]{"not a protobuf at all", ""}) {
                kinesis.putRecord(r -> r.streamName("messi-" + name).partitionKey("x")
                        .data(SdkBytes.fromByteArray(foreign.isEmpty() ? new byte[]{18, 1, 'x'} : foreign.getBytes(StandardCharsets.UTF_8))));
            }
            try (MessiProducer producer = topic.producer()) {
                producer.publish(message("good", null));
            }
            try (KinesisMessiStreamingConsumer consumer =
                         (KinesisMessiStreamingConsumer) shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
                assertEquals(consumer.receive(10, TimeUnit.SECONDS).getExternalId(), "good");
                assertEquals(consumer.skippedRecords(), 2);
            }
        }
    }

    @Test
    public void thatAMissingStreamIsNotCreatedUnlessAsked() {
        try (MessiClient client = KinesisUnderTest.create(Map.of("stream.autocreate", "false"))) {
            MessiTopic topic = client.topicOf(newTopic());
            expectThrows(MessiException.class, topic::producer);
            expectThrows(MessiException.class, topic::shards);
            expectThrows(IllegalArgumentException.class, () -> client.topicOf("not a stream name").producer());
        }
    }

    private static void split(Faults faults, String stream, String shardId) throws InterruptedException {
        var shard = faults.real.listShards(r -> r.streamName(stream)).shards().stream()
                .filter(s -> s.shardId().equals(shardId)).findFirst().orElseThrow();
        BigInteger middle = new BigInteger(shard.hashKeyRange().startingHashKey())
                .add(new BigInteger(shard.hashKeyRange().endingHashKey())).shiftRight(1);
        faults.real.splitShard(r -> r.streamName(stream).shardToSplit(shardId).newStartingHashKey(middle.toString()));
        Thread.sleep(200);
        while (faults.real.describeStreamSummary(r -> r.streamName(stream)).streamDescriptionSummary().streamStatus()
                != StreamStatus.ACTIVE) {
            Thread.sleep(100);
        }
    }

    private static List<String> drain(MessiShard shard, MessiCursor cursor) throws InterruptedException {
        List<String> ids = new ArrayList<>();
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(cursor)) {
            MessiMessage message;
            while ((message = consumer.receive(2, TimeUnit.SECONDS)) != null) {
                ids.add(message.getExternalId());
            }
        }
        return ids.stream().sorted().toList();
    }

    @Test
    public void thatAShardKeepsWorkingWhenSplitShardsExpire() throws Exception {
        Faults faults = new Faults();
        try (KinesisMessiClient client = client(faults)) {
            String name = newTopic();
            String stream = "messi-" + name;
            MessiTopic topic = client.topicOf(name);
            MessiShard shard = topic.shardOf("0");
            MessiMessage[] keys = new MessiMessage[8];
            try (MessiProducer producer = topic.producer()) {
                producer.publish(message("first", "k0"));
                split(faults, stream, "shardId-000000000000"); // into 1 and 2
                split(faults, stream, "shardId-000000000001"); // into 3 and 4
                for (int i = 0; i < keys.length; i++) {
                    keys[i] = message("new" + i, "k" + i);
                }
                producer.publish(keys);
            }
            List<String> all = Stream.of(keys).map(MessiMessage::getExternalId).sorted().toList();
            faults.expired.addAll(List.of("shardId-000000000000", "shardId-000000000001"));

            assertEquals(topic.shards(), List.of("0"));
            assertEquals(drain(shard, shard.cursorAtTrimHorizon()), all);
            assertEquals(drain(shard, shard.cursorOfCheckpoint(
                    "{\"shard\":\"0\",\"positions\":{\"shardId-000000000000\":\"oldest\"}}")), all);
            try (MessiStreamingConsumer head = shard.streamingConsumer(shard.cursorHead());
                 MessiProducer producer = topic.producer()) {
                producer.publish(message("later", "k1"));
                assertEquals(head.receive(10, TimeUnit.SECONDS).getExternalId(), "later");
            }
        }
    }

    @Test
    public void thatATimeTheServiceThinksIsAheadAndThrottledIteratorsAreHandled() throws Exception {
        Faults faults = new Faults();
        try (KinesisMessiClient client = client(faults)) {
            MessiTopic topic = client.topicOf(newTopic());
            MessiShard shard = topic.shardOf("0");
            try (MessiProducer producer = topic.producer()) {
                producer.publish(message("a", null));
                Thread.sleep(100);
                faults.throttleNextIterators.set(3);
                try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorHead())) {
                    faults.clockAhead = true;
                    consumer.seek(System.currentTimeMillis());
                    producer.publish(message("b", null));
                    assertEquals(consumer.receive(10, TimeUnit.SECONDS).getExternalId(), "b");
                }
            }
        }
    }

    @Test
    public void thatAUlidCursorLongBeforeTheFirstRecordLosesNone() throws Exception {
        Faults faults = new Faults();
        try (KinesisMessiClient client = client(faults)) {
            MessiTopic topic = client.topicOf(newTopic());
            MessiShard shard = topic.shardOf("0");
            try (MessiProducer producer = topic.producer()) {
                producer.publish(message("m1", null), message("m2", null), message("m3", null));
            }
            ULID.Value early = MessiULIDUtils.beginningOf(System.currentTimeMillis() - 300_000);
            assertEquals(drain(shard, shard.cursorOf().ulid(early).build()), List.of("m1", "m2", "m3"));
        }
    }


    @Test
    public void thatAShardThatExpiresWhileItIsReadLeadsOn() throws Exception {
        Faults faults = new Faults();
        try (KinesisMessiClient client = client(faults)) {
            String name = newTopic();
            MessiTopic topic = client.topicOf(name);
            MessiShard shard = topic.shardOf("0");
            try (MessiProducer producer = topic.producer()) {
                producer.publish(message("old", "k0"));
                split(faults, "messi-" + name, "shardId-000000000000");
                try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
                    faults.expired.add("shardId-000000000000"); // before the consumer has come to its end
                    assertEquals(consumer.receive(10, TimeUnit.SECONDS).getExternalId(), "old");
                    producer.publish(message("new", "k0"));
                    assertEquals(consumer.receive(10, TimeUnit.SECONDS).getExternalId(), "new");
                    String checkpoint = consumer.currentPosition().checkpoint();
                    assertEquals(drain(shard, shard.cursorOfCheckpoint(checkpoint)), List.of());
                }
            }
        }
    }

    @Test
    public void thatAUlidCursorAfterAQuietTimeFindsWhatCameFirstInAnyKinesisShard() throws Exception {
        Faults faults = new Faults();
        try (KinesisMessiClient client = client(faults)) {
            String name = newTopic();
            MessiTopic topic = client.topicOf(name);
            MessiShard shard = topic.shardOf("0");
            topic.producer().close(); // creates the stream
            split(faults, "messi-" + name, "shardId-000000000000");
            MessiMessage[] messages = new MessiMessage[8]; // keys on both sides of the split
            for (int i = 0; i < messages.length; i++) {
                messages[i] = message("m" + i, "k" + i);
            }
            try (MessiProducer producer = topic.producer()) {
                for (MessiMessage message : messages) {
                    producer.publish(message);
                    Thread.sleep(20);
                }
            }
            ULID.Value early = MessiULIDUtils.beginningOf(System.currentTimeMillis() - 300_000);
            assertEquals(drain(shard, shard.cursorOf().ulid(early).build()),
                    Stream.of(messages).map(MessiMessage::getExternalId).toList());
        }
    }

    @Test
    public void thatSearchesEndOnAStreamThatIsNeverQuiet() throws Exception {
        Faults faults = new Faults();
        try (KinesisMessiClient client = client(faults)) {
            MessiTopic topic = client.topicOf(newTopic());
            MessiShard shard = topic.shardOf("0");
            AtomicBoolean stop = new AtomicBoolean();
            try (MessiProducer producer = topic.producer()) {
                producer.publish(message("first", "k"));
                Thread busy = new Thread(() -> {
                    while (!stop.get()) {
                        producer.publish(message("noise", "k"));
                    }
                });
                busy.start();
                try {
                    long start = System.nanoTime();
                    shard.streamingConsumer(shard.cursorOf().ulid(MessiULIDUtils.beginningOf(System.currentTimeMillis())).build()).close();
                    shard.streamingConsumer(shard.cursorOf()
                            .ulid(MessiULIDUtils.beginningOf(System.currentTimeMillis() + 300_000)).build()).close();
                    expectThrows(MessiNoSuchExternalIdException.class, () -> shard.streamingConsumer(shard.cursorOf()
                            .externalId("not there", Instant.now(), Duration.ofHours(1)).build()));
                    long seconds = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start);
                    assertTrue(seconds < 20, "searching took " + seconds + " s");
                } finally {
                    stop.set(true);
                    busy.join();
                }
            }
        }
    }

}
