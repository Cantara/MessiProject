package no.cantara.messi.tck;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiMetadataClient;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiQueuingConsumer;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.api.MessiTopic;
import no.cantara.messi.protos.MessiMessage;
import org.testng.annotations.Test;

import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

/**
 * Lifecycle, errors, interrupts and metadata.
 */
public abstract class MessiClientTck extends AbstractMessiTck {

    @Test
    public void thatHandlesKnowTheirNames() {
        MessiTopic named = client.topicOf("tck-names");
        assertEquals(named.name(), "tck-names");
        assertEquals(named.client(), client);
        assertEquals(shard.topic(), topic);
        assertEquals(shard.id(), topic.firstShard());
        try (MessiProducer producer = named.producer()) {
            assertEquals(producer.topic(), "tck-names");
        }
    }

    @Test
    public void thatAClosedProducerRefusesToPublish() {
        MessiProducer producer = topic.producer();
        assertFalse(producer.isClosed());
        producer.close();
        producer.close();
        assertTrue(producer.isClosed());
        assertThrows(MessiClosedException.class, () -> producer.publish(message("a")));
        assertThrows(MessiClosedException.class, () -> producer.publishAsync(message("a")));
    }

    @Test
    public void thatClosingTheClientClosesEverything() {
        MessiProducer producer = topic.producer();
        AutoCloseable consumer = shard.supportsStreaming()
                ? shard.streamingConsumer(shard.cursorHead())
                : shard.queuingConsumer();
        client.close();
        client.close();
        assertTrue(client.isClosed());
        assertTrue(topic.isClosed());
        assertTrue(shard.isClosed());
        assertTrue(producer.isClosed());
        assertTrue(consumer instanceof MessiStreamingConsumer
                ? ((MessiStreamingConsumer) consumer).isClosed()
                : ((MessiQueuingConsumer) consumer).isClosed());
        assertThrows(MessiClosedException.class, () -> client.topicOf("tck-after-close"));
        assertThrows(MessiClosedException.class, () -> topic.producer());
    }

    @Test
    public void thatATopicCanBeUsedAgainAfterItsHandleIsClosed() {
        topic.close();
        assertTrue(topic.isClosed());
        MessiTopic again = client.topicOf(topic.name());
        assertFalse(again.isClosed());
        try (MessiProducer producer = again.producer()) {
            producer.publish(message("a"));
        }
    }

    @Test
    public void thatNullMessagesAreRefused() {
        try (MessiProducer producer = topic.producer()) {
            assertThrows(NullPointerException.class, () -> producer.publish(message("a"), null));
        }
    }

    @Test
    public void thatUnsupportedConsumersAreRefused() {
        assertEquals(shard.supportsStreaming(), has(Capability.STREAMING));
        assertEquals(shard.supportsQueuing(), has(Capability.QUEUING));
        if (!has(Capability.STREAMING)) {
            assertThrows(UnsupportedOperationException.class, () -> shard.streamingConsumer(null));
        }
        if (!has(Capability.QUEUING)) {
            assertThrows(UnsupportedOperationException.class, () -> shard.queuingConsumer());
        }
        if (!has(Capability.LAST_MESSAGE)) {
            assertThrows(UnsupportedOperationException.class, () -> shard.lastMessage());
        }
    }

    @Test
    public void thatAnUnknownShardIsRefused() {
        if (topic.shards() != null) {
            assertThrows(IllegalArgumentException.class, () -> topic.shardOf("no-such-shard"));
        }
    }

    @Test
    @Requires(Capability.STREAMING)
    public void thatCloseWakesAStreamingReceive() throws Exception {
        MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorHead());
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread receiver = new Thread(() -> {
            try {
                consumer.receive(1, TimeUnit.MINUTES);
            } catch (Throwable t) {
                thrown.set(t);
            }
        });
        receiver.start();
        Thread.sleep(200);
        consumer.close();
        receiver.join(patience().toMillis());
        assertFalse(receiver.isAlive(), "receive did not return after close");
        assertTrue(thrown.get() instanceof MessiClosedException, "thrown: " + thrown.get());
        assertThrows(MessiClosedException.class, () -> consumer.receive(1, TimeUnit.SECONDS));
    }

    @Test
    @Requires(Capability.STREAMING)
    public void thatCloseFailsAPendingStreamingReceiveAsync() throws Exception {
        MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorHead());
        CompletableFuture<? extends MessiMessage> future = consumer.receiveAsync();
        consumer.close();
        try {
            future.get(patience().toMillis(), TimeUnit.MILLISECONDS);
            throw new AssertionError("the future completed normally");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof MessiClosedException, "cause: " + e.getCause());
        }
    }

    @Test
    @Requires(Capability.STREAMING)
    public void thatAnInterruptedStreamingReceiveThrows() throws Exception {
        try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorHead())) {
            assertInterrupts(() -> consumer.receive(1, TimeUnit.MINUTES));
        }
    }

    @Test
    @Requires(Capability.QUEUING)
    public void thatCloseWakesAQueuingReceive() throws Exception {
        MessiQueuingConsumer consumer = shard.queuingConsumer();
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread receiver = new Thread(() -> {
            try {
                consumer.receive(1, TimeUnit.MINUTES);
            } catch (Throwable t) {
                thrown.set(t);
            }
        });
        receiver.start();
        Thread.sleep(200);
        consumer.close();
        receiver.join(patience().toMillis());
        assertFalse(receiver.isAlive(), "receive did not return after close");
        assertTrue(thrown.get() instanceof MessiClosedException, "thrown: " + thrown.get());
    }

    @Test
    @Requires(Capability.QUEUING)
    public void thatAnInterruptedQueuingReceiveThrows() throws Exception {
        try (MessiQueuingConsumer consumer = shard.queuingConsumer()) {
            assertInterrupts(() -> consumer.receive(1, TimeUnit.MINUTES));
        }
    }

    private interface Blocking {
        void run() throws Exception;
    }

    private void assertInterrupts(Blocking blocking) throws InterruptedException {
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread receiver = new Thread(() -> {
            try {
                blocking.run();
            } catch (Throwable t) {
                thrown.set(t);
            }
        });
        receiver.start();
        Thread.sleep(300);
        receiver.interrupt();
        receiver.join(patience().toMillis());
        assertFalse(receiver.isAlive(), "receive did not return after interrupt");
        assertTrue(thrown.get() instanceof InterruptedException, "thrown: " + thrown.get());
    }

    @Test
    @Requires(Capability.METADATA)
    public void thatMetadataIsKept() {
        MessiMetadataClient metadata = topic.metadata();
        assertEquals(metadata.topic(), topic.name());
        assertNull(metadata.get("missing"));
        assertEquals(metadata.keys(), Set.of());
        metadata.remove("missing");

        byte[] value = "value-1".getBytes(StandardCharsets.UTF_8);
        metadata.put("key-1", value).put("key/with:odd chars æ", "value-2".getBytes(StandardCharsets.UTF_8));
        value[0] = 'X';

        MessiMetadataClient again = topic.metadata();
        assertEquals(again.keys(), Set.of("key-1", "key/with:odd chars æ"));
        assertEquals(new String(again.get("key-1"), StandardCharsets.UTF_8), "value-1");
        assertEquals(new String(again.get("key/with:odd chars æ"), StandardCharsets.UTF_8), "value-2");

        again.put("key-1", "value-3".getBytes(StandardCharsets.UTF_8));
        assertEquals(new String(metadata.get("key-1"), StandardCharsets.UTF_8), "value-3");

        again.remove("key-1");
        assertNull(metadata.get("key-1"));
        assertEquals(metadata.keys(), Set.of("key/with:odd chars æ"));
        assertEquals(client.topicOf(newTopicName()).metadata().keys(), Set.of(), "metadata belongs to its topic");
    }

    @Test
    @Requires(Capability.RETAINS)
    public void thatAProducerRefusesAUlidFarInTheFuture() {
        MessiMessage future = message("future").toBuilder()
                .setUlid(no.cantara.messi.api.MessiULIDUtils.toMessiUlid(
                        no.cantara.messi.api.MessiULIDUtils.beginningOf(System.currentTimeMillis() + 3_600_000)))
                .build();
        try (MessiProducer producer = topic.producer()) {
            assertThrows(IllegalArgumentException.class, () -> producer.publish(future));
            producer.publish(message("after"));
        }
        assertNotNull(topic);
    }
}
