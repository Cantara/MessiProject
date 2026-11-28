package no.cantara.messi.kinesis;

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
}
