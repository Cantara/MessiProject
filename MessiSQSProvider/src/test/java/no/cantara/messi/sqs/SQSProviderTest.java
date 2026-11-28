package no.cantara.messi.sqs;

import com.google.protobuf.ByteString;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiQueuingAsyncMessageHandle;
import no.cantara.messi.api.MessiQueuingConsumer;
import no.cantara.messi.api.MessiQueuingMessageHandle;
import no.cantara.messi.api.MessiTopic;
import no.cantara.messi.protos.MessiMessage;
import org.testng.annotations.Test;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

/**
 * What is SQS's own.
 */
public class SQSProviderTest {

    private static String newTopic() {
        return "it-" + UUID.randomUUID().toString().substring(0, 13);
    }

    private static MessiMessage message(String externalId) {
        return MessiMessage.newBuilder().setExternalId(externalId).build();
    }

    private static MessiQueuingConsumer consumer(MessiClient client, String topic) {
        return client.topicOf(topic).shardOf("0").queuingConsumer();
    }

    @Test
    public void thatWhatIsNotAMessiMessageEndsInTheDeadLetterQueue() throws Exception {
        String topic = newTopic();
        try (MessiClient client = SQSUnderTest.create(Map.of("queue.visibility-timeout-seconds", "1",
                "queue.max-receive-count", "2"));
             SqsClient sqs = SQSUnderTest.sqsClient();
             MessiQueuingConsumer consumer = consumer(client, topic)) {
            String url = sqs.getQueueUrl(r -> r.queueName("messi-" + topic)).queueUrl();
            sqs.sendMessage(r -> r.queueUrl(url).messageBody("not json at all"));
            sqs.sendMessage(r -> r.queueUrl(url).messageBody("{\"some\":\"other object\"}"));
            try (MessiProducer producer = client.topicOf(topic).producer()) {
                producer.publish(message("good"));
            }

            List<String> received = new ArrayList<>();
            String deadLetters = sqs.getQueueUrl(r -> r.queueName("messi-" + topic + "-dlq")).queueUrl();
            Set<String> dead = new HashSet<>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (dead.size() < 2 && System.nanoTime() < deadline) {
                MessiQueuingMessageHandle handle = consumer.receive(1, TimeUnit.SECONDS);
                if (handle != null) {
                    received.add(handle.message().getExternalId());
                    handle.ack();
                }
                for (Message message : sqs.receiveMessage(r -> r.queueUrl(deadLetters).maxNumberOfMessages(10)).messages()) {
                    dead.add(message.body());
                }
            }
            assertEquals(dead, Set.of("not json at all", "{\"some\":\"other object\"}"));
            assertEquals(received, List.of("good"));
        }
    }

    @Test
    public void thatACreatedQueueHasARedrivePolicy() {
        String topic = newTopic();
        try (MessiClient client = SQSUnderTest.create();
             SqsClient sqs = SQSUnderTest.sqsClient();
             MessiProducer producer = client.topicOf(topic).producer()) {
            String url = sqs.getQueueUrl(r -> r.queueName("messi-" + topic)).queueUrl();
            Map<QueueAttributeName, String> attributes = sqs.getQueueAttributes(r -> r.queueUrl(url)
                    .attributeNames(QueueAttributeName.ALL)).attributes();
            assertEquals(attributes.get(QueueAttributeName.VISIBILITY_TIMEOUT), "3");
            assertTrue(attributes.get(QueueAttributeName.REDRIVE_POLICY).contains("messi-" + topic + "-dlq"));
        }
    }

    @Test
    public void thatAMissingQueueIsNotCreatedUnlessAsked() {
        try (MessiClient client = SQSUnderTest.create(Map.of("queue.autocreate", "false"))) {
            MessiTopic topic = client.topicOf(newTopic());
            assertThrows(MessiException.class, topic::producer);
            assertThrows(MessiException.class, () -> topic.shardOf("0").queuingConsumer());
            assertThrows(IllegalArgumentException.class, () -> client.topicOf("no.dots.allowed").producer());
        }
    }

    @Test
    public void thatLargeMessagesAreSentInBatchesThatFit() throws Exception {
        String topic = newTopic();
        ByteString data = ByteString.copyFrom(new byte[60_000]); // 80 000 characters of base64
        List<MessiMessage> messages = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            messages.add(MessiMessage.newBuilder().setExternalId("m" + i).putData("d", data).build());
        }
        try (MessiClient client = SQSUnderTest.create(Map.of("queue.visibility-timeout-seconds", "60"));
             MessiQueuingConsumer consumer = consumer(client, topic);
             MessiProducer producer = client.topicOf(topic).producer()) {
            producer.publish(messages);
            Set<String> ids = new HashSet<>();
            for (int i = 0; i < messages.size(); i++) {
                MessiQueuingMessageHandle handle = consumer.receive(10, TimeUnit.SECONDS);
                assertNotNull(handle);
                assertEquals(handle.message().getDataOrThrow("d"), data);
                ids.add(handle.message().getExternalId());
                handle.ack();
            }
            assertEquals(ids.size(), 12);
        }
    }

    @Test
    public void thatTextSqsWouldRefuseSurvives() throws Exception {
        String topic = newTopic();
        String text = "a\u0000b\u0001c￾d￿e 😀 \n\t";
        try (MessiClient client = SQSUnderTest.create();
             MessiQueuingConsumer consumer = consumer(client, topic);
             MessiProducer producer = client.topicOf(topic).producer()) {
            producer.publish(message(text));
            MessiQueuingMessageHandle handle = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(handle);
            assertEquals(handle.message().getExternalId(), text);
            handle.ack();
        }
    }

    @Test
    public void thatTheProviderIsFilledIn() throws Exception {
        String topic = newTopic();
        long before = System.currentTimeMillis();
        try (MessiClient client = SQSUnderTest.create();
             MessiQueuingConsumer consumer = consumer(client, topic);
             MessiProducer producer = client.topicOf(topic).producer()) {
            producer.publish(message("a"));
            MessiMessage received = consumer.receive(10, TimeUnit.SECONDS).message();
            assertEquals(received.getProvider().getTechnology(), "sqs");
            assertEquals(received.getProvider().getShardId(), "0");
            assertTrue(received.getProvider().getPublishedTimestamp() >= before);
            assertTrue(!received.getProvider().getSequenceNumber().isEmpty(), "the SQS message id");
            assertEquals(received.getFirstProvider(), received.getProvider());
        }
    }

    @Test
    public void thatShortTimeoutsAreKept() throws Exception {
        try (MessiClient client = SQSUnderTest.create(Map.of("queue.long-poll-seconds", "20"));
             MessiQueuingConsumer consumer = consumer(client, newTopic())) {
            consumer.receive(0, TimeUnit.SECONDS); // warm up the connection
            long start = System.nanoTime();
            assertNull(consumer.receive(200, TimeUnit.MILLISECONDS));
            long waited = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(waited >= 200 && waited < 900, "waited " + waited + " ms");
            start = System.nanoTime();
            assertNull(consumer.receive(2500, TimeUnit.MILLISECONDS));
            waited = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(waited >= 2500 && waited < 3500, "waited " + waited + " ms");
        }
    }

    @Test
    public void thatGivenUpReceivesDoNotHideTheNextMessage() throws Exception {
        String topic = newTopic();
        try (MessiClient client = SQSUnderTest.create(Map.of("queue.visibility-timeout-seconds", "600",
                "queue.long-poll-seconds", "2"));
             MessiQueuingConsumer consumer = consumer(client, topic);
             MessiProducer producer = client.topicOf(topic).producer()) {
            CompletableFuture<?> cancelled = consumer.receiveAsync();
            Thread.sleep(300);
            cancelled.cancel(false);
            AtomicReference<Throwable> thrown = new AtomicReference<>();
            Thread interrupted = new Thread(() -> {
                try {
                    consumer.receive(1, TimeUnit.MINUTES);
                } catch (Throwable t) {
                    thrown.set(t);
                }
            });
            interrupted.start();
            Thread.sleep(300);
            interrupted.interrupt();
            interrupted.join(5_000);
            assertTrue(thrown.get() instanceof InterruptedException, "thrown: " + thrown.get());

            producer.publish(message("a")); // while a long poll nobody waits for may still be under way
            MessiQueuingAsyncMessageHandle handle = consumer.receiveAsync().get(15, TimeUnit.SECONDS);
            assertEquals(handle.message().getExternalId(), "a");
            handle.ack().get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    public void thatAClosingConsumerDoesNotKeepAMessage() throws Exception {
        String topic = newTopic();
        try (MessiClient client = SQSUnderTest.create(Map.of("queue.visibility-timeout-seconds", "600",
                "queue.long-poll-seconds", "3"));
             MessiProducer producer = client.topicOf(topic).producer()) {
            MessiQueuingConsumer closing = consumer(client, topic);
            closing.receiveAsync();
            Thread.sleep(500);
            Thread publisher = new Thread(() -> {
                try {
                    Thread.sleep(300);
                } catch (InterruptedException e) {
                    return;
                }
                producer.publish(message("a"));
            });
            publisher.start();
            closing.close(); // the message arrives while close waits for the poll
            publisher.join();
            try (MessiQueuingConsumer next = consumer(client, topic)) {
                MessiQueuingMessageHandle handle = next.receive(10, TimeUnit.SECONDS);
                assertNotNull(handle, "the message stayed hidden");
                handle.ack();
            }
        }
    }
}
