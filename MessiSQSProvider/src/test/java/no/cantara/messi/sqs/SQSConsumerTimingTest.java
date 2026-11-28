package no.cantara.messi.sqs;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiQueuingAsyncMessageHandle;
import no.cantara.messi.api.MessiQueuingConsumer;
import no.cantara.messi.api.MessiQueuingMessageHandle;
import no.cantara.messi.api.MessiTopic;
import no.cantara.messi.protos.MessiMessage;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

/**
 * How receive, cancel and close behave while long polls are under way.
 */
public class SQSConsumerTimingTest {

    private static final Map<String, String> LONG = Map.of("queue.long-poll-seconds", "8",
            "queue.visibility-timeout-seconds", "60");

    private static String newTopic() {
        return "timing-" + UUID.randomUUID().toString().substring(0, 13);
    }

    private static MessiMessage message(String externalId) {
        return MessiMessage.newBuilder().setExternalId(externalId).build();
    }

    private static long secondsSince(long start) {
        return TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start);
    }

    @Test
    public void thatReceiveKeepsItsTimeoutBesideReceiveAsync() throws Exception {
        try (MessiClient client = SQSUnderTest.create(LONG);
             MessiQueuingConsumer consumer = client.topicOf(newTopic()).shardOf("0").queuingConsumer()) {
            CompletableFuture<? extends MessiQueuingAsyncMessageHandle> pending = consumer.receiveAsync();
            long start = System.nanoTime();
            assertNull(consumer.receive(1, TimeUnit.SECONDS));
            assertTrue(secondsSince(start) < 4, "waited " + secondsSince(start));
            pending.cancel(false);
            start = System.nanoTime();
            assertNull(consumer.receive(100, TimeUnit.MILLISECONDS));
            assertTrue(secondsSince(start) < 3, "waited " + secondsSince(start));
        }
    }

    @Test
    public void thatAMessageIsNotLeftHiddenByAClosedConsumer() throws Exception {
        try (MessiClient client = SQSUnderTest.create(LONG)) {
            MessiTopic topic = client.topicOf(newTopic());
            MessiQueuingConsumer closed = topic.shardOf("0").queuingConsumer();
            CompletableFuture<? extends MessiQueuingAsyncMessageHandle> pending = closed.receiveAsync();
            Thread.sleep(500);
            Thread publisher = new Thread(() -> {
                try (MessiProducer producer = topic.producer()) {
                    Thread.sleep(500);
                    producer.publish(message("x"));
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            });
            publisher.start();
            closed.close(); // while its long poll is under way
            publisher.join();
            assertTrue(expectThrows(ExecutionException.class, pending::get).getCause() instanceof MessiClosedException);
            try (MessiQueuingConsumer consumer = topic.shardOf("0").queuingConsumer()) {
                MessiQueuingMessageHandle handle = consumer.receive(15, TimeUnit.SECONDS);
                assertNotNull(handle, "well within the visibility timeout");
                assertEquals(handle.message().getExternalId(), "x");
                handle.ack();
            }
        }
    }

    @Test
    public void thatManyConsumersCloseTogether() throws Exception {
        MessiClient client = SQSUnderTest.create(Map.of("queue.long-poll-seconds", "5"));
        MessiTopic topic = client.topicOf(newTopic());
        List<CompletableFuture<?>> pending = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            pending.add(topic.shardOf("0").queuingConsumer().receiveAsync());
        }
        Thread.sleep(500);
        long start = System.nanoTime();
        try (MessiProducer producer = client.topicOf(newTopic()).producer()) {
            producer.publish(message("not starved of connections"));
        }
        assertTrue(secondsSince(start) < 4, "publishing took " + secondsSince(start));
        start = System.nanoTime();
        client.close();
        assertTrue(secondsSince(start) < 12, "closing took " + secondsSince(start));
        assertTrue(pending.stream().allMatch(CompletableFuture::isDone));
    }

    @Test
    public void thatAVeryLongTimeoutWorks() throws Exception {
        try (MessiClient client = SQSUnderTest.create()) {
            MessiTopic topic = client.topicOf(newTopic());
            try (MessiQueuingConsumer consumer = topic.shardOf("0").queuingConsumer();
                 MessiProducer producer = topic.producer()) {
                producer.publish(message("a"));
                MessiQueuingMessageHandle handle = consumer.receive(Integer.MAX_VALUE, TimeUnit.DAYS);
                assertEquals(handle.message().getExternalId(), "a");
                handle.ack();
            }
        }
    }
}
