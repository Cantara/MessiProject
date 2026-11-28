package no.cantara.messi.tck;

import static org.testng.Assert.expectThrows;
import java.util.concurrent.ExecutionException;
import no.cantara.messi.api.MessiClosedException;
import com.google.protobuf.ByteString;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiQueuingAsyncMessageHandle;
import no.cantara.messi.api.MessiQueuingConsumer;
import no.cantara.messi.api.MessiQueuingMessageHandle;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.protos.MessiProvider;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

/**
 * Queues promise delivery, not order: the tests compare sets.
 */
public abstract class MessiQueuingTck extends AbstractMessiTck {

    private MessiQueuingMessageHandle receive(MessiQueuingConsumer consumer) throws InterruptedException {
        MessiQueuingMessageHandle handle = consumer.receive((int) patience().toMillis(), TimeUnit.MILLISECONDS);
        assertNotNull(handle, "no message within " + patience());
        return handle;
    }

    private MessiQueuingMessageHandle receiveNothing(MessiQueuingConsumer consumer) throws InterruptedException {
        return consumer.receive((int) silence().toMillis(), TimeUnit.MILLISECONDS);
    }

    private Set<String> receiveAndAck(MessiQueuingConsumer consumer, int count) throws InterruptedException {
        Set<String> ids = new HashSet<>();
        for (int i = 0; i < count; i++) {
            MessiQueuingMessageHandle handle = receive(consumer);
            assertTrue(ids.add(handle.message().getExternalId()), "delivered twice: " + handle.message().getExternalId());
            handle.ack();
        }
        return ids;
    }

    @Test
    @Requires({Capability.QUEUING, Capability.RETAINS})
    public void thatAllFieldsOfAQueuedMessageSurvive() throws Exception {
        MessiProvider origin = MessiProvider.newBuilder().setTechnology("JUNIT").setPublishedTimestamp(123).build();
        MessiMessage published = message("a/b c:æ").toBuilder()
                .setPartitionKey("pk")
                .setFirstProvider(origin)
                .putAttributes("key1", "value1")
                .putData("binary", ByteString.copyFrom(new byte[]{0, 1, 2, -1}))
                .build();
        try (MessiQueuingConsumer consumer = shard.queuingConsumer()) {
            publish(published);
            MessiQueuingMessageHandle handle = receive(consumer);
            MessiMessage message = handle.message();
            assertTrue(message.hasUlid());
            assertEquals(message.getExternalId(), published.getExternalId());
            assertEquals(message.getPartitionKey(), "pk");
            assertEquals(message.getFirstProvider(), origin);
            assertEquals(message.getAttributesMap(), published.getAttributesMap());
            assertEquals(message.getDataMap(), published.getDataMap());
            assertTrue(!message.getProvider().getTechnology().isEmpty());
            handle.ack();
        }
    }

    @Test
    @Requires({Capability.QUEUING, Capability.RETAINS})
    public void thatMessagesPublishedBeforeTheConsumerAreDelivered() throws Exception {
        publish("a", "b", "c");
        try (MessiQueuingConsumer consumer = shard.queuingConsumer()) {
            assertEquals(receiveAndAck(consumer, 3), Set.of("a", "b", "c"));
        }
    }

    @Test
    @Requires({Capability.QUEUING, Capability.RETAINS})
    public void thatTwentyFiveMessagesCanBePublishedAtOnce() throws Exception {
        List<MessiMessage> batch = new ArrayList<>();
        Set<String> ids = new HashSet<>();
        for (int i = 0; i < 25; i++) {
            ids.add("m" + i);
            batch.add(message("m" + i));
        }
        try (MessiQueuingConsumer consumer = shard.queuingConsumer();
             MessiProducer producer = topic.producer()) {
            producer.publish(batch);
            assertEquals(receiveAndAck(consumer, 25), ids);
            assertNull(receiveNothing(consumer));
        }
    }

    @Test
    @Requires({Capability.QUEUING, Capability.RETAINS})
    public void thatAReceiveOnADrainedQueueWaits() throws Exception {
        try (MessiQueuingConsumer consumer = shard.queuingConsumer()) {
            publish("a");
            receive(consumer).ack();
            long start = System.nanoTime();
            assertNull(consumer.receive(1, TimeUnit.SECONDS));
            assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(900), "receive returned early");
        }
    }

    @Test
    @Requires({Capability.QUEUING, Capability.RETAINS})
    public void thatReceiveAsyncDeliversAndAcks() throws Exception {
        try (MessiQueuingConsumer consumer = shard.queuingConsumer()) {
            CompletableFuture<? extends MessiQueuingAsyncMessageHandle> future = consumer.receiveAsync();
            publish("a");
            MessiQueuingAsyncMessageHandle handle = future.get(patience().toMillis(), TimeUnit.MILLISECONDS);
            assertEquals(handle.message().getExternalId(), "a");
            handle.ack().get(patience().toMillis(), TimeUnit.MILLISECONDS);
            assertNull(receiveNothing(consumer));
        }
    }

    @Test
    @Requires({Capability.QUEUING, Capability.RETAINS})
    public void thatReceiveKeepsItsTimeoutBesideAPendingReceiveAsync() throws Exception {
        try (MessiQueuingConsumer consumer = shard.queuingConsumer()) {
            consumer.receiveAsync();
            long start = System.nanoTime();
            assertNull(receiveNothing(consumer));
            assertTrue(System.nanoTime() - start < patience().toNanos() / 2, "receive did not keep its timeout");
        }
    }

    @Test
    @Requires({Capability.QUEUING, Capability.RETAINS})
    public void thatACancelledReceiveAsyncLeavesTheMessage() throws Exception {
        try (MessiQueuingConsumer consumer = shard.queuingConsumer()) {
            consumer.receiveAsync().cancel(false);
            publish("a");
            MessiQueuingMessageHandle handle = receive(consumer);
            assertEquals(handle.message().getExternalId(), "a");
            handle.ack();
        }
    }

    @Test
    @Requires({Capability.QUEUING})
    public void thatCloseFailsAPendingReceiveAsync() throws Exception {
        MessiQueuingConsumer consumer = shard.queuingConsumer();
        CompletableFuture<? extends MessiQueuingAsyncMessageHandle> pending = consumer.receiveAsync();
        consumer.close();
        ExecutionException failure = expectThrows(ExecutionException.class,
                () -> pending.get(patience().toMillis(), TimeUnit.MILLISECONDS));
        assertTrue(failure.getCause() instanceof MessiClosedException, String.valueOf(failure.getCause()));
    }

    @Test
    @Requires({Capability.QUEUING, Capability.RETAINS})
    public void thatCompetingConsumersShareTheQueue() throws Exception {
        try (MessiQueuingConsumer one = shard.queuingConsumer(); MessiQueuingConsumer two = shard.queuingConsumer()) {
            publish("a", "b", "c", "d", "e", "f", "g", "h");
            Set<String> ids = new HashSet<>();
            long deadline = System.nanoTime() + patience().toNanos();
            while (ids.size() < 8 && System.nanoTime() < deadline) {
                for (MessiQueuingConsumer consumer : List.of(one, two)) {
                    MessiQueuingMessageHandle handle = consumer.receive(100, TimeUnit.MILLISECONDS);
                    if (handle != null) {
                        assertTrue(ids.add(handle.message().getExternalId()), "delivered twice");
                        handle.ack();
                    }
                }
            }
            assertEquals(ids, Set.of("a", "b", "c", "d", "e", "f", "g", "h"));
        }
    }

    @Test
    @Requires({Capability.QUEUING, Capability.RETAINS, Capability.REDELIVERY})
    public void thatAnUnackedMessageIsDeliveredAgain() throws Exception {
        try (MessiQueuingConsumer consumer = shard.queuingConsumer()) {
            publish("acked", "forgotten");
            Set<String> first = new HashSet<>();
            for (int i = 0; i < 2; i++) {
                MessiQueuingMessageHandle handle = receive(consumer);
                first.add(handle.message().getExternalId());
                if (handle.message().getExternalId().equals("acked")) {
                    handle.ack();
                }
            }
            assertEquals(first, Set.of("acked", "forgotten"));
            MessiQueuingMessageHandle again = receive(consumer);
            assertEquals(again.message().getExternalId(), "forgotten");
            again.ack();
            assertNull(receiveNothing(consumer));
        }
    }
}
