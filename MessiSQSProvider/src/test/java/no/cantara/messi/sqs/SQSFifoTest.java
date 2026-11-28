package no.cantara.messi.sqs;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiQueuingConsumer;
import no.cantara.messi.api.MessiQueuingMessageHandle;
import no.cantara.messi.api.MessiTopic;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.protos.MessiOrdering;
import org.testng.annotations.Test;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

public class SQSFifoTest {

    private static final Map<String, String> FIFO = Map.of("queue.fifo", "true");

    private static String newTopic() {
        return "fifo-" + UUID.randomUUID().toString().substring(0, 13);
    }

    private static MessiMessage message(String externalId, String partitionKey) {
        MessiMessage.Builder builder = MessiMessage.newBuilder().setExternalId(externalId);
        return partitionKey == null ? builder.build() : builder.setPartitionKey(partitionKey).build();
    }

    @Test
    public void thatEachGroupArrivesInOrder() throws Exception {
        try (MessiClient client = SQSUnderTest.create(FIFO)) {
            MessiTopic topic = client.topicOf(newTopic());
            try (MessiQueuingConsumer consumer = topic.shardOf("0").queuingConsumer();
                 MessiProducer producer = topic.producer()) {
                String[] keys = {"a", "b", "a key with spaces and æ", null};
                List<MessiMessage> messages = new ArrayList<>();
                for (int i = 0; i < 40; i++) {
                    messages.add(message("m" + i, keys[i % keys.length]));
                }
                producer.publish(messages);
                Map<String, Integer> last = new HashMap<>();
                for (int i = 0; i < messages.size(); i++) {
                    MessiQueuingMessageHandle handle = consumer.receive(10, TimeUnit.SECONDS);
                    assertNotNull(handle, "after " + i);
                    int number = Integer.parseInt(handle.message().getExternalId().substring(1));
                    String key = handle.message().getPartitionKey();
                    assertTrue(number > last.getOrDefault(key, -1), "out of order in " + key);
                    last.put(key, number);
                    handle.ack();
                }
                assertNull(consumer.receive(1, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    public void thatTheOrderingGroupIsTheMessageGroupAndTheQueuesAreFifo() {
        String name = newTopic();
        try (MessiClient client = SQSUnderTest.create(FIFO); SqsClient sqs = SQSUnderTest.sqsClient()) {
            try (MessiProducer producer = client.topicOf(name).producer()) {
                MessiMessage grouped = message("g", "the key").toBuilder()
                        .setOrdering(MessiOrdering.newBuilder().setGroup("the-group").setSequenceNumber(1))
                        .build();
                producer.publish(grouped, grouped); // the same message twice is stored twice
            }
            String url = sqs.getQueueUrl(r -> r.queueName("messi-" + name + ".fifo")).queueUrl();
            var received = sqs.receiveMessage(r -> r.queueUrl(url).maxNumberOfMessages(10).waitTimeSeconds(2)
                    .messageSystemAttributeNames(MessageSystemAttributeName.MESSAGE_GROUP_ID)).messages();
            assertEquals(received.size(), 2);
            assertEquals(received.get(0).attributes().get(MessageSystemAttributeName.MESSAGE_GROUP_ID), "the-group");

            String deadLetters = sqs.getQueueUrl(r -> r.queueName("messi-" + name + "-dlq.fifo")).queueUrl();
            for (String queue : new String[]{url, deadLetters}) {
                assertEquals(sqs.getQueueAttributes(r -> r.queueUrl(queue).attributeNames(QueueAttributeName.FIFO_QUEUE))
                        .attributes().get(QueueAttributeName.FIFO_QUEUE), "true");
            }
        }
    }
}
