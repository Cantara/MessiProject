package no.cantara.messi.avro;

import com.google.protobuf.ByteString;
import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiNoSuchExternalIdException;
import no.cantara.messi.api.MessiPartialPublishException;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiShard;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.api.MessiTopic;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.api.MessiWriterConflictException;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiShardRouter;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class AvroEngineTest {

    private static final String TOPIC = "topic";

    private final List<AvroMessiClient> clients = new ArrayList<>();
    private MemoryAvroStore store;
    private Path root;

    @BeforeMethod
    public void setUp() throws IOException {
        store = new MemoryAvroStore();
        root = Files.createTempDirectory(Files.createDirectories(Paths.get("target")), "engine-");
    }

    @AfterMethod
    public void tearDown() {
        for (AvroMessiClient client : clients) {
            try {
                client.close();
            } catch (MessiException e) {
                // the tests that break the store expect this
            }
        }
        clients.clear();
    }

    // ---- helpers

    private static final class Settings {
        long maxSeconds = 3600;
        long maxBytes = 64 * 1024 * 1024;
        int maxPending = 4;
        long closeTimeout = 20;
        int attempts = 3;
        String codec;
        int shards = 1;
    }

    private AvroMessiClient client(String temp, Settings s) {
        AvroMessiClient client = new AvroMessiClient(store, new AvroSettings(root.resolve(temp), s.maxSeconds, s.maxBytes,
                4096, s.maxPending, s.closeTimeout, 20, 30_000, s.attempts, s.codec, s.shards), "test");
        clients.add(client);
        return client;
    }

    private AvroMessiClient client(String temp) {
        return client(temp, new Settings());
    }

    private static MessiMessage message(String externalId) {
        return MessiMessage.newBuilder().setExternalId(externalId).putData("d", ByteString.copyFromUtf8(externalId)).build();
    }

    private static MessiMessage message(String externalId, ULID.Value ulid) {
        return message(externalId).toBuilder().setUlid(MessiULIDUtils.toMessiUlid(ulid)).build();
    }

    private static List<String> names(String prefix, int from, int to) {
        return IntStream.range(from, to).mapToObj(i -> prefix + i).collect(Collectors.toList());
    }

    private static void publishOneByOne(MessiProducer producer, List<String> ids) {
        ids.forEach(id -> producer.publish(message(id)));
    }

    private static MessiShard shardOf(AvroMessiClient client) {
        return client.topicOf(TOPIC).shardOf("0");
    }

    private static List<String> readAll(AvroMessiClient client) throws InterruptedException {
        try (MessiStreamingConsumer consumer = shardOf(client).streamingConsumer(shardOf(client).cursorAtTrimHorizon())) {
            return drain(consumer);
        }
    }

    private static List<String> drain(MessiStreamingConsumer consumer) throws InterruptedException {
        List<String> ids = new ArrayList<>();
        MessiMessage message;
        while ((message = consumer.receive(0, TimeUnit.MILLISECONDS)) != null) {
            ids.add(message.getExternalId());
        }
        return ids;
    }

    private List<Path> buffered(String temp) throws IOException {
        try (Stream<Path> files = Files.walk(root.resolve(temp))) {
            return files.filter(Files::isRegularFile)
                    .filter(file -> !file.getFileName().toString().equals(".lock"))
                    .sorted()
                    .collect(Collectors.toList());
        }
    }

    private static void waitFor(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "timed out");
            Thread.sleep(10);
        }
    }

    // ---- segments

    @Test
    public void thatManySegmentsReadAsOneStream() throws Exception {
        Settings settings = new Settings();
        settings.maxBytes = 600;
        AvroMessiClient client = client("a", settings);
        List<String> ids = names("m", 0, 200);
        try (MessiProducer producer = client.topicOf(TOPIC).producer()) {
            publishOneByOne(producer, ids);
        }
        assertTrue(store.segments().size() > 20, "segments: " + store.segments().size());
        assertEquals(readAll(client), ids);
        assertTrue(buffered("a").isEmpty(), "uploaded windows are removed: " + buffered("a"));

        AvroMessiClient reader = client("b");
        assertEquals(readAll(reader), ids);
        MessiShard shard = shardOf(reader);
        assertEquals(shard.lastMessage().getExternalId(), "m199");
        assertEquals(shard.lastMessage().getProvider().getSequenceNumber(), "200");
        for (int i : new int[]{0, 1, 57, 128, 198, 199}) {
            String sequence = Integer.toString(i + 1);
            try (MessiStreamingConsumer consumer = shard.streamingConsumer(
                    shard.cursorOf().providerSequenceNumber(sequence).inclusive(true).build())) {
                MessiMessage found = consumer.receive(1, TimeUnit.SECONDS);
                assertEquals(found.getExternalId(), "m" + i);
                try (MessiStreamingConsumer after = shard.streamingConsumer(
                        shard.cursorOfCheckpoint(shard.cursorAfter(found).checkpoint()))) {
                    assertEquals(drain(after), names("m", i + 1, 200));
                }
                try (MessiStreamingConsumer byUlid = shard.streamingConsumer(shard.cursorOf()
                        .ulid(MessiULIDUtils.toUlid(found.getUlid())).inclusive(true).build())) {
                    assertEquals(byUlid.receive(1, TimeUnit.SECONDS).getExternalId(), "m" + i);
                }
            }
        }
    }

    @Test
    public void thatSeekAndExternalIdSearchWorkAcrossSegments() throws Exception {
        Settings settings = new Settings();
        settings.maxBytes = 400;
        AvroMessiClient client = client("a", settings);
        try (MessiProducer producer = client.topicOf(TOPIC).producer()) {
            publishOneByOne(producer, names("old", 0, 30));
            Thread.sleep(20);
        }
        long between = System.currentTimeMillis();
        Thread.sleep(20);
        try (MessiProducer producer = client.topicOf(TOPIC).producer()) {
            publishOneByOne(producer, names("new", 0, 30));
        }
        MessiShard shard = shardOf(client);
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
            consumer.seek(between);
            assertEquals(drain(consumer), names("new", 0, 30));
        }
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOf()
                .externalId("new7", Instant.now(), Duration.ofMinutes(1)).inclusive(true).build())) {
            assertEquals(consumer.receive(1, TimeUnit.SECONDS).getExternalId(), "new7");
        }
        assertThrows(MessiNoSuchExternalIdException.class, () -> shard.streamingConsumer(shard.cursorOf()
                .externalId("old1", Instant.ofEpochMilli(between + 10_000), Duration.ofSeconds(1)).build()));
    }

    @Test
    public void thatAUlidStoredLateIsStillFound() throws Exception {
        long now = System.currentTimeMillis();
        ULID.Value late = MessiULIDUtils.beginningOf(now - 3_600_000);
        AvroMessiClient client = client("a");
        MessiTopic topic = client.topicOf(TOPIC);
        for (int i = 0; i < 10; i++) {
            try (MessiProducer producer = topic.producer()) { // a segment each
                producer.publish(i == 6 ? message("late", late) : message("m" + i));
            }
        }
        assertEquals(store.segments().size(), 10);
        MessiShard shard = shardOf(client);
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOf().ulid(late).inclusive(true).build())) {
            assertEquals(drain(consumer), List.of("late", "m7", "m8", "m9"));
        }
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorOf()
                .externalId("late", Instant.ofEpochMilli(late.timestamp()), Duration.ofSeconds(1)).inclusive(true).build())) {
            assertEquals(consumer.receive(1, TimeUnit.SECONDS).getExternalId(), "late");
        }
    }

    @Test
    public void thatAQuietProducersWindowIsUploadedByTime() throws Exception {
        Settings settings = new Settings();
        settings.maxSeconds = 1;
        AvroMessiClient client = client("a", settings);
        try (MessiProducer producer = client.topicOf(TOPIC).producer()) {
            producer.publish(message("a"));
            assertTrue(store.segments().isEmpty(), "not before the window is sealed");
            waitFor(() -> store.segments().size() == 1);
            assertEquals(readAll(client), List.of("a"));
        }
        assertEquals(store.segments().size(), 1, "an empty window is not uploaded");
    }

    @Test
    public void thatAWaitingConsumerSeesAnotherClientsSegments() throws Exception {
        AvroMessiClient reader = client("r");
        MessiShard shard = shardOf(reader);
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorHead())) {
            CompletableFuture<?> next = consumer.receiveAsync();
            AvroMessiClient writer = client("w");
            try (MessiProducer producer = writer.topicOf(TOPIC).producer()) {
                producer.publish(message("from elsewhere"));
            }
            assertEquals(((MessiMessage) next.get(5, TimeUnit.SECONDS)).getExternalId(), "from elsewhere");
        }
    }

    @Test
    public void thatCompressedSegmentsRead() throws Exception {
        Settings settings = new Settings();
        settings.codec = "deflate";
        settings.maxBytes = 500;
        AvroMessiClient client = client("a", settings);
        try (MessiProducer producer = client.topicOf(TOPIC).producer()) {
            publishOneByOne(producer, names("m", 0, 40));
        }
        assertEquals(readAll(client), names("m", 0, 40));
        assertEquals(shardOf(client).lastMessage().getExternalId(), "m39");
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void thatAnUnknownCodecIsRefused() {
        Settings settings = new Settings();
        settings.codec = "no-such-codec";
        client("a", settings);
    }

    @Test
    public void thatTopicNamesDoNotCollide() throws Exception {
        List<String> topics = List.of("name", "Name", "na/me", "na%2fme", ".", "..", "con", "a/shards/0", "æ ø");
        AvroMessiClient client = client("a");
        for (String topic : topics) {
            try (MessiProducer producer = client.topicOf(topic).producer()) {
                producer.publish(message(topic));
            }
        }
        for (String topic : topics) {
            MessiShard shard = client.topicOf(topic).shardOf("0");
            try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
                assertEquals(drain(consumer), List.of(topic));
            }
        }
        assertThrows(IllegalArgumentException.class, () -> client.topicOf(""));
        assertThrows(IllegalArgumentException.class, () -> client.topicOf("x".repeat(300)));
        assertThrows(IllegalArgumentException.class, () -> client.topicOf(TOPIC).metadata().get("k".repeat(128)));
    }

    // ---- one writer

    @Test
    public void thatTheSecondWriterOfAShardLoses() throws Exception {
        AvroMessiClient first = client("a");
        AvroMessiClient second = client("b");
        MessiProducer one = first.topicOf(TOPIC).producer();
        MessiProducer two = second.topicOf(TOPIC).producer();
        one.publish(message("one"));
        two.publish(message("two"));
        one.close();
        MessiException lost = expectThrows(MessiWriterConflictException.class, two::close);
        assertTrue(lost.getMessage().contains(TOPIC));
        assertEquals(readAll(client("r")), List.of("one"));
        assertEquals(buffered("b").stream().filter(file -> file.toString().endsWith(".invalid")).count(), 1,
                "what was not stored is kept: " + buffered("b"));

        try (MessiProducer again = second.topicOf(TOPIC).producer()) {
            again.publish(message("three"));
        }
        assertEquals(readAll(client("r2")), List.of("one", "three"));
    }

    @Test
    public void thatAWriterNoticesAnotherWhenItsNextWindowOpens() {
        Settings settings = new Settings();
        settings.maxBytes = 1; // every call seals
        AvroMessiClient first = client("a", settings);
        MessiProducer one = first.topicOf(TOPIC).producer();
        one.publish(message("one"));
        waitUntil(() -> store.segments().size() == 1);
        try (MessiProducer two = client("b").topicOf(TOPIC).producer()) {
            two.publish(message("two"));
        } catch (MessiWriterConflictException e) {
            throw new AssertionError("the second writer started from the end", e);
        }
        assertThrows(MessiWriterConflictException.class, () -> one.publish(message("again")));
        one.close(); // already reported, and nothing is left behind
    }

    private static void waitUntil(java.util.function.BooleanSupplier condition) {
        try {
            waitFor(condition);
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    public void thatTwoClientsCannotShareABufferFolder() {
        AvroMessiClient first = client("shared");
        AvroMessiClient second = client("shared");
        try (MessiProducer one = first.topicOf(TOPIC).producer()) {
            assertThrows(MessiWriterConflictException.class, () -> second.topicOf(TOPIC).producer());
        }
        try (MessiProducer two = second.topicOf(TOPIC).producer()) {
            two.publish(message("a"));
        }
    }

    // ---- failures

    @Test
    public void thatAFailedUploadKeepsTheWindowForTheNextWriter() throws Exception {
        Settings settings = new Settings();
        settings.attempts = 2;
        AtomicInteger tries = new AtomicInteger();
        store.beforeCreate = key -> {
            tries.incrementAndGet();
            throw new IOException("store down");
        };
        AvroMessiClient client = client("a", settings);
        MessiProducer producer = client.topicOf(TOPIC).producer();
        producer.publish(message("a"), message("b"));
        assertThrows(MessiException.class, producer::close);
        assertEquals(tries.get(), 2);
        assertTrue(store.segments().isEmpty());
        assertEquals(buffered("a").size(), 1);

        store.beforeCreate = key -> {
        };
        try (MessiProducer next = client.topicOf(TOPIC).producer()) {
            assertEquals(readAll(client), List.of("a", "b"), "recovered when the writer started");
            next.publish(message("c"));
        }
        assertEquals(readAll(client), List.of("a", "b", "c"));
        assertTrue(buffered("a").isEmpty(), buffered("a").toString());
    }

    @Test
    public void thatALostAnswerStoresNothingTwice() throws Exception {
        AtomicInteger creates = new AtomicInteger();
        store.afterCreate = key -> {
            if (creates.incrementAndGet() == 1) {
                throw new IOException("the answer was lost");
            }
        };
        AvroMessiClient client = client("a");
        try (MessiProducer producer = client.topicOf(TOPIC).producer()) {
            producer.publish(message("a"));
        }
        assertEquals(creates.get(), 2);
        assertEquals(readAll(client), List.of("a"));
    }

    @Test
    public void thatPublishingWaitsWhenUploadsFallBehind() throws Exception {
        Settings settings = new Settings();
        settings.maxBytes = 1;
        settings.maxPending = 2;
        CountDownLatch open = new CountDownLatch(1);
        store.beforeCreate = key -> open.await();
        AvroMessiClient client = client("a", settings);
        MessiProducer producer = client.topicOf(TOPIC).producer();
        CompletableFuture<Void> publishing = CompletableFuture.runAsync(() -> publishOneByOne(producer, names("m", 0, 6)));
        Thread.sleep(500);
        assertFalse(publishing.isDone(), "publishing must wait");
        assertTrue(buffered("a").size() <= 3, "bounded: " + buffered("a"));
        open.countDown();
        publishing.get(10, TimeUnit.SECONDS);
        producer.close();
        assertEquals(readAll(client), names("m", 0, 6));
    }

    @Test
    public void thatCloseGivesUpAfterItsTimeoutAndKeepsTheData() throws Exception {
        Settings settings = new Settings();
        settings.closeTimeout = 1;
        CountDownLatch open = new CountDownLatch(1);
        store.beforeCreate = key -> open.await();
        AvroMessiClient client = client("a", settings);
        MessiProducer producer = client.topicOf(TOPIC).producer();
        producer.publish(message("a"));
        assertThrows(MessiException.class, producer::close);
        assertEquals(buffered("a").size(), 1);
        open.countDown();

        try (MessiProducer next = client("a").topicOf(TOPIC).producer()) {
            next.publish(message("b"));
        }
        assertEquals(readAll(client("r")), List.of("a", "b"));
    }

    @Test
    public void thatCloseTimesOutAlsoWhenPublishingIsHeldBack() throws Exception {
        Settings settings = new Settings();
        settings.maxBytes = 1;
        settings.maxPending = 1;
        settings.closeTimeout = 1;
        CountDownLatch open = new CountDownLatch(1);
        store.beforeCreate = key -> open.await();
        AvroMessiClient client = client("a", settings);
        MessiProducer producer = client.topicOf(TOPIC).producer();
        CompletableFuture<Void> publishing = CompletableFuture.runAsync(() -> publishOneByOne(producer, names("m", 0, 3)));
        Thread.sleep(300);
        assertFalse(publishing.isDone());
        CompletableFuture<Void> closing = CompletableFuture.runAsync(client::close);
        java.util.concurrent.ExecutionException failed = expectThrows(java.util.concurrent.ExecutionException.class,
                () -> closing.get(10, TimeUnit.SECONDS));
        assertTrue(failed.getCause() instanceof MessiException, String.valueOf(failed.getCause()));
        open.countDown();
    }

    // ---- recovery

    /**
     * A crash can cut the window file anywhere. Whatever is left, whole publish calls are recovered, in order.
     */
    @Test
    public void thatAWindowCutAnywhereRecoversWholeCalls() throws Exception {
        AvroMessiClient crashing = client("a");
        MessiProducer producer = crashing.topicOf(TOPIC).producer();
        for (int call = 0; call < 4; call++) {
            producer.publish(message(call + "a"), message(call + "b"), message(call + "c"));
        }
        Path window = buffered("a").get(0);
        byte[] content = Files.readAllBytes(window);
        Path relative = root.resolve("a").relativize(window);

        int previous = 0;
        for (int length = 0; length <= content.length; length++) {
            store.objects.clear();
            Path temp = root.resolve("cut" + length);
            Path copy = temp.resolve(relative);
            Files.createDirectories(copy.getParent());
            Files.write(copy, java.util.Arrays.copyOf(content, length));
            AvroMessiClient recovering = client("cut" + length);
            recovering.topicOf(TOPIC).producer().close();
            List<String> recovered = readAll(recovering);
            assertEquals(recovered.size() % 3, 0, "whole calls at length " + length + ": " + recovered);
            assertTrue(recovered.size() >= previous, "never less with more of the file");
            for (int i = 0; i < recovered.size(); i++) {
                assertEquals(recovered.get(i), (i / 3) + "" + "abc".charAt(i % 3));
            }
            previous = recovered.size();
            assertTrue(buffered("cut" + length).isEmpty(), "nothing left at " + length);
            recovering.close();
            clients.remove(recovering);
        }
        assertEquals(previous, 12, "the whole file recovers every call");
        store.objects.clear();
    }

    @Test
    public void thatAWindowUploadedBeforeTheCrashIsNotStoredAgain() throws Exception {
        AvroMessiClient client = client("a");
        List<byte[]> uploaded = new ArrayList<>();
        List<Path> sealed = new ArrayList<>();
        store.beforeCreate = key -> {
            sealed.add(buffered("a").get(0));
            uploaded.add(Files.readAllBytes(sealed.get(0)));
        };
        try (MessiProducer producer = client.topicOf(TOPIC).producer()) {
            producer.publish(message("a"));
        }
        store.beforeCreate = key -> {
        };
        Files.write(sealed.get(0), uploaded.get(0)); // as if the crash came before the removal

        try (MessiProducer producer = client("a").topicOf(TOPIC).producer()) {
            producer.publish(message("b"));
        }
        assertEquals(readAll(client("r")), List.of("a", "b"));
        assertTrue(buffered("a").isEmpty());
    }

    @Test
    public void thatALeftoverThatDoesNotFollowIsSetAside() throws Exception {
        AvroMessiClient crashing = client("a");
        MessiProducer producer = crashing.topicOf(TOPIC).producer();
        producer.publish(message("buffered"));
        Path window = buffered("a").get(0);
        Path copy = root.resolve("b").resolve(root.resolve("a").relativize(window));
        Files.createDirectories(copy.getParent());
        Files.copy(window, copy);
        try (MessiProducer other = client("w").topicOf(TOPIC).producer()) {
            other.publish(message("meanwhile"));
        }
        AvroMessiClient recovering = client("b");
        assertThrows(MessiWriterConflictException.class, () -> recovering.topicOf(TOPIC).producer());
        assertEquals(buffered("b").stream().filter(file -> file.toString().endsWith(".invalid")).count(), 1);
        try (MessiProducer next = recovering.topicOf(TOPIC).producer()) {
            next.publish(message("after"));
        }
        assertEquals(readAll(recovering), List.of("meanwhile", "after"));
        assertThrows(MessiException.class, producer::close);
    }

    @Test
    public void thatALeftoverOfAnotherStoreIsNotUploaded() throws Exception {
        AvroMessiClient crashing = client("a");
        MessiProducer producer = crashing.topicOf(TOPIC).producer();
        producer.publish(message("for the first store"));
        Path window = buffered("a").get(0);
        Path copy = root.resolve("b").resolve(root.resolve("a").relativize(window));
        Files.createDirectories(copy.getParent());
        Files.copy(window, copy);
        MemoryAvroStore first = store;
        store = new MemoryAvroStore();
        AvroMessiClient elsewhere = client("b");
        MessiException refused = expectThrows(MessiException.class, () -> elsewhere.topicOf(TOPIC).producer());
        assertTrue(refused.getMessage().contains(first.location()), refused.getMessage());
        assertTrue(store.segments().isEmpty());
        assertTrue(Files.exists(copy), "left as it is");
        assertNull(shardOf(elsewhere).lastMessage());
        store = first;
    }

    // ---- shards

    private static MessiMessage keyed(String externalId, String partitionKey) {
        return message(externalId).toBuilder().setPartitionKey(partitionKey).build();
    }

    /**
     * A partition key that the router sends to the shard.
     */
    private static String keyOf(int shard, int shardCount) {
        for (int i = 0; ; i++) {
            if (MessiShardRouter.shardIndexOf("k" + i, shardCount) == shard) {
                return "k" + i;
            }
        }
    }

    private AvroMessiClient sharded(String temp, int shards) {
        Settings s = new Settings();
        s.shards = shards;
        return client(temp, s);
    }

    private static List<String> readShard(MessiTopic topic, String shardId, int expected) throws InterruptedException {
        MessiShard shard = topic.shardOf(shardId);
        List<String> ids = new ArrayList<>();
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
            for (int i = 0; i < expected; i++) {
                ids.add(consumer.receive(5, TimeUnit.SECONDS).getExternalId());
            }
            assertNull(consumer.receive(100, TimeUnit.MILLISECONDS));
        }
        return ids;
    }

    @Test
    public void thatATopicKeepsTheShardCountItWasCreatedWith() throws Exception {
        MessiTopic reader = sharded("reader", 8).topicOf(TOPIC);
        assertEquals(reader.shards().size(), 8, "a topic that is not there yet");
        assertNull(store.get("topic/shard-count"), "reading creates nothing");

        try (MessiProducer producer = sharded("a", 2).topicOf(TOPIC).producer()) {
            producer.publish(keyed("first", keyOf(1, 2)));
        }
        assertEquals(reader.shards(), List.of("0", "1"));
        assertThrows(IllegalArgumentException.class, () -> reader.shardOf("2"));
        assertThrows(IllegalArgumentException.class, () -> reader.shardOf("01"));
        try (MessiProducer producer = sharded("b", 8).topicOf(TOPIC).producer()) {
            producer.publish(keyed("second", keyOf(1, 2)));
        }
        assertEquals(readShard(reader, "1", 2), List.of("first", "second"));
        assertEquals(reader.metadata().keys(), java.util.Set.of(), "the count is not user metadata");
    }

    @Test
    public void thatATopicWithoutAShardCountHasOne() throws Exception {
        try (MessiProducer producer = client("a").topicOf(TOPIC).producer()) {
            producer.publish(message("old"));
        }
        store.delete("topic/shard-count"); // as 1.0 left it
        assertEquals(sharded("b", 4).topicOf(TOPIC).shards(), List.of("0"));
        try (MessiProducer producer = sharded("c", 4).topicOf(TOPIC).producer()) {
            producer.publish(keyed("new", keyOf(3, 4)));
        }
        assertEquals(readShard(sharded("d", 4).topicOf(TOPIC), "0", 2), List.of("old", "new"));
        assertEquals(new String(store.get("topic/shard-count")), "1");
    }

    @Test
    public void thatTwoProcessesCanWriteDifferentShards() throws Exception {
        MessiProducer first = sharded("a", 2).topicOf(TOPIC).producer();
        MessiProducer second = sharded("b", 2).topicOf(TOPIC).producer();
        first.publish(keyed("a0", keyOf(0, 2)));
        second.publish(keyed("b0", keyOf(1, 2)));
        first.publish(keyed("a1", keyOf(0, 2)));
        second.publish(keyed("b1", keyOf(1, 2)));
        first.close();
        second.close();
        MessiTopic topic = sharded("c", 2).topicOf(TOPIC);
        assertEquals(readShard(topic, "0", 2), List.of("a0", "a1"));
        assertEquals(readShard(topic, "1", 2), List.of("b0", "b1"));
    }

    @Test
    public void thatTheSameShardStillHasOneWriter() {
        MessiProducer first = sharded("a", 2).topicOf(TOPIC).producer();
        MessiProducer second = sharded("b", 2).topicOf(TOPIC).producer();
        first.publish(keyed("first", keyOf(0, 2)));
        second.publish(keyed("second", keyOf(0, 2)));
        first.close();
        assertThrows(MessiWriterConflictException.class, second::close);
    }

    @Test
    public void thatACallOverSeveralShardsCanBePartlyPublished() throws Exception {
        Settings everyCallItsOwnSegment = new Settings();
        everyCallItsOwnSegment.shards = 2;
        everyCallItsOwnSegment.maxBytes = 1;
        MessiProducer producer = client("a", everyCallItsOwnSegment).topicOf(TOPIC).producer();
        producer.publish(keyed("first", keyOf(1, 2)));
        while (!store.exists("topic/shards/1/segments/0000000000000000000.avro")) {
            Thread.sleep(10);
        }
        try (MessiProducer other = sharded("b", 2).topicOf(TOPIC).producer()) {
            other.publish(keyed("other", keyOf(1, 2))); // takes the next segment of shard 1
        }

        MessiPartialPublishException e = expectThrows(MessiPartialPublishException.class,
                () -> producer.publish(keyed("kept", keyOf(0, 2)), keyed("lost", keyOf(1, 2))));
        assertTrue(e.getCause() instanceof MessiWriterConflictException, String.valueOf(e.getCause()));
        assertEquals(e.published().stream().map(MessiMessage::getExternalId).toList(), List.of("kept"));
        assertEquals(e.unpublished().stream().map(MessiMessage::getExternalId).toList(), List.of("lost"));
        assertTrue(e.published().get(0).hasUlid() && e.unpublished().get(0).hasUlid());
        producer.close(); // the conflict was reported, and nothing is left behind
        assertEquals(readShard(sharded("reader", 2).topicOf(TOPIC), "0", 1), List.of("kept"));
    }

    @Test
    public void thatARefusedCallStoresNothingInAnyShard() throws Exception {
        MessiTopic topic = sharded("a", 2).topicOf(TOPIC);
        try (MessiProducer producer = topic.producer()) {
            MessiMessage tooFarAhead = message("ahead", MessiULIDUtils.beginningOf(System.currentTimeMillis() + 3_600_000))
                    .toBuilder().setPartitionKey(keyOf(1, 2)).build();
            assertThrows(IllegalArgumentException.class,
                    () -> producer.publish(keyed("ok", keyOf(0, 2)), tooFarAhead));
        }
        assertEquals(readShard(topic, "0", 0), List.of());
        assertEquals(store.segments(), List.of());
    }

    @Test
    public void thatLeftoversOfEveryShardAreRecovered() throws Exception {
        AvroMessiClient first = sharded("a", 4);
        MessiProducer producer = first.topicOf(TOPIC).producer();
        producer.publish(keyed("s3", keyOf(3, 4)), keyed("s1", keyOf(1, 4)));
        store.beforeCreate = key -> {
            throw new IOException("the store is down");
        };
        assertThrows(MessiException.class, producer::close);
        store.beforeCreate = key -> {
        };

        try (MessiProducer recovering = sharded("a", 4).topicOf(TOPIC).producer()) {
            assertEquals(readShard(sharded("reader", 4).topicOf(TOPIC), "3", 1), List.of("s3"));
            assertEquals(readShard(sharded("reader2", 4).topicOf(TOPIC), "1", 1), List.of("s1"));
        }
    }

    @Test
    public void thatEveryProducerLearnsThatAnotherWriterLeftItsMessagesOut() {
        AvroMessiClient client = client("a");
        MessiProducer first = client.topicOf(TOPIC).producer();
        MessiProducer second = client.topicOf(TOPIC).producer();
        first.publish(message("a"));
        MessiProducer other = client("b").topicOf(TOPIC).producer();
        other.publish(message("theirs"));
        other.close();
        assertThrows(MessiWriterConflictException.class, second::close);
        assertThrows(MessiWriterConflictException.class, first::close);
    }

    @Test
    public void thatAWindowWithAnUnknownCodecIsKept() throws Exception {
        Settings settings = new Settings();
        settings.attempts = 1;
        store.beforeCreate = key -> {
            throw new IOException("store down");
        };
        MessiProducer producer = client("a", settings).topicOf(TOPIC).producer();
        producer.publish(message("a"));
        assertThrows(MessiException.class, producer::close);
        store.beforeCreate = key -> {
        };
        Path window = buffered("a").get(0);
        byte[] original = Files.readAllBytes(window);
        String header = new String(original, StandardCharsets.ISO_8859_1);
        assertTrue(header.contains("avro.codec"), "the header names its codec");
        byte[] unknown = header.replaceFirst("null", "nonn").getBytes(StandardCharsets.ISO_8859_1);
        Files.write(window, unknown);

        assertThrows(MessiException.class, () -> client("a", settings).topicOf(TOPIC).producer());
        assertEquals(Files.readAllBytes(window), unknown, "kept as it is");
        Files.write(window, original);
        client("a", settings).topicOf(TOPIC).producer().close();
        assertEquals(store.segments().size(), 1);
    }

    @Test
    public void thatClosingTheClientWaitsForAProducerThatAnotherThreadCloses() throws Exception {
        CountDownLatch uploading = new CountDownLatch(1);
        store.beforeCreate = key -> {
            uploading.countDown();
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                throw new IOException(e);
            }
        };
        AvroMessiClient client = client("a");
        MessiProducer producer = client.topicOf(TOPIC).producer();
        producer.publish(message("a"));
        Thread closing = new Thread(producer::close);
        closing.start();
        assertTrue(uploading.await(10, TimeUnit.SECONDS));
        client.close();
        assertEquals(store.segments().size(), 1, "the upload was finished when close returned");
        closing.join();
    }

    @Test
    public void thatClosingOneProducerDoesNotWaitForLaterWindows() throws Exception {
        Settings settings = new Settings();
        settings.maxBytes = 1;
        settings.closeTimeout = 3;
        store.beforeCreate = key -> {
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                throw new IOException(e);
            }
        };
        AvroMessiClient client = client("a", settings);
        MessiProducer closing = client.topicOf(TOPIC).producer();
        MessiProducer busy = client.topicOf(TOPIC).producer();
        closing.publish(message("a"));
        AtomicBoolean stop = new AtomicBoolean();
        // several of them: with one, a close that publishers can overtake still gets through most of the time
        Runnable publishing = () -> {
            while (!stop.get()) {
                busy.publish(message("b"));
            }
        };
        List<Thread> publishers = IntStream.range(0, 8).mapToObj(i -> new Thread(publishing)).collect(Collectors.toList());
        publishers.forEach(Thread::start);
        try {
            Thread.sleep(200);
            closing.close();
        } finally {
            stop.set(true);
            for (Thread publisher : publishers) {
                publisher.join();
            }
            busy.close();
        }
    }
}
