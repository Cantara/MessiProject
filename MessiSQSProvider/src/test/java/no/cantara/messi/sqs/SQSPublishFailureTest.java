package no.cantara.messi.sqs;

import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiPartialPublishException;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.protos.MessiMessage;
import org.testng.annotations.Test;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchResultEntry;
import software.amazon.awssdk.services.sqs.model.SqsException;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.Collections;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.core.exception.AbortedException;
import no.cantara.messi.api.MessiQueuingConsumer;
import java.util.function.Function;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

/**
 * What an emulator does not show: failures of SendMessageBatch, and the requests made, from a stand-in for the SQS
 * client.
 */
public class SQSPublishFailureTest {

    /**
     * Answers each batch with what the script says: for each entry null (stored), or a failure.
     */
    private static final class ScriptedSqs implements SqsClient {
        private final Function<Integer, Function<SendMessageBatchRequestEntry, BatchResultErrorEntry>> script;
        final List<List<String>> batches = new ArrayList<>();
        final List<String> stored = new ArrayList<>();
        final List<List<SendMessageBatchRequestEntry>> requests = new ArrayList<>();

        private ScriptedSqs(Function<Integer, Function<SendMessageBatchRequestEntry, BatchResultErrorEntry>> script) {
            this.script = script;
        }

        @Override
        public GetQueueUrlResponse getQueueUrl(GetQueueUrlRequest request) {
            return GetQueueUrlResponse.builder().queueUrl("scripted://" + request.queueName()).build();
        }

        @Override
        public SendMessageBatchResponse sendMessageBatch(SendMessageBatchRequest request) {
            batches.add(request.entries().stream().map(SendMessageBatchRequestEntry::messageBody).toList());
            requests.add(request.entries());
            Function<SendMessageBatchRequestEntry, BatchResultErrorEntry> answer = script.apply(batches.size());
            List<SendMessageBatchResultEntry> successful = new ArrayList<>();
            List<BatchResultErrorEntry> failed = new ArrayList<>();
            for (SendMessageBatchRequestEntry entry : request.entries()) {
                BatchResultErrorEntry error = answer.apply(entry);
                if (error == null) {
                    stored.add(entry.messageBody());
                    successful.add(SendMessageBatchResultEntry.builder().id(entry.id()).messageId("m").build());
                } else {
                    failed.add(error);
                }
            }
            return SendMessageBatchResponse.builder().successful(successful).failed(failed).build();
        }

        final List<Integer> waits = Collections.synchronizedList(new ArrayList<>());

        @Override
        public ReceiveMessageResponse receiveMessage(ReceiveMessageRequest request) {
            waits.add(request.waitTimeSeconds());
            try {
                Thread.sleep(request.waitTimeSeconds() * 1000L);
            } catch (InterruptedException e) {
                throw AbortedException.builder().cause(e).build();
            }
            return ReceiveMessageResponse.builder().build();
        }

        @Override
        public String serviceName() {
            return "sqs";
        }

        @Override
        public void close() {
        }
    }

    private static SQSMessiClient client(SqsClient sqs) {
        return new SQSMessiClient(sqs, new SQSMessiSettings("", false, 30, 5, "-dlq", 1, 3, 1, 30_000, false, false));
    }

    private static MessiMessage[] messages(int count) {
        MessiMessage[] messages = new MessiMessage[count];
        for (int i = 0; i < count; i++) {
            messages[i] = MessiMessage.newBuilder().setExternalId("m" + i).build();
        }
        return messages;
    }

    private static BatchResultErrorEntry failure(SendMessageBatchRequestEntry entry, boolean senderFault) {
        return BatchResultErrorEntry.builder().id(entry.id()).code("Broken").message("scripted").senderFault(senderFault).build();
    }

    private static boolean is(SendMessageBatchRequestEntry entry, String externalId) {
        return entry.messageBody().contains("\"" + externalId + "\"");
    }

    private static List<String> ids(List<MessiMessage> messages) {
        return messages.stream().map(MessiMessage::getExternalId).toList();
    }

    @Test
    public void thatAnIdleConsumerLongPolls() throws Exception {
        ScriptedSqs sqs = new ScriptedSqs(batch -> entry -> null);
        try (SQSMessiClient client = client(sqs);
             MessiQueuingConsumer consumer = client.topicOf("t").shardOf("0").queuingConsumer()) {
            consumer.receive(1, TimeUnit.SECONDS);
            assertEquals(sqs.waits, List.of(1), "one request for one second, not a run of short ones");
            sqs.waits.clear();
            consumer.receiveAsync();
            Thread.sleep(2500);
            assertTrue(sqs.waits.size() <= 3 && sqs.waits.stream().allMatch(wait -> wait == 1), "waits: " + sqs.waits);
        }
    }

    @Test
    public void thatBatchesHaveAtMostTenEntries() {
        ScriptedSqs sqs = new ScriptedSqs(batch -> entry -> null);
        try (SQSMessiClient client = client(sqs); MessiProducer producer = client.topicOf("t").producer()) {
            producer.publish(messages(25));
        }
        assertEquals(sqs.batches.stream().map(List::size).toList(), List.of(10, 10, 5));
    }

    @Test
    public void thatAFailedMessageIsSentAgainAsItWas() {
        ScriptedSqs sqs = new ScriptedSqs(batch -> entry -> batch == 1 && is(entry, "m1") ? failure(entry, false) : null);
        try (SQSMessiClient client = client(sqs); MessiProducer producer = client.topicOf("t").producer()) {
            producer.publish(messages(3));
        }
        assertEquals(sqs.batches.size(), 2);
        assertEquals(sqs.batches.get(1), List.of(sqs.batches.get(0).get(1)), "only the failed one, same ULID and body");
        assertEquals(sqs.stored.size(), 3);
    }

    @Test
    public void thatAttemptsEndAndTheCallerLearnsWhatWasPublished() {
        ScriptedSqs sqs = new ScriptedSqs(batch -> entry -> is(entry, "m1") ? failure(entry, false) : null);
        try (SQSMessiClient client = client(sqs); MessiProducer producer = client.topicOf("t").producer()) {
            MessiPartialPublishException e = expectThrows(MessiPartialPublishException.class, () -> producer.publish(messages(12)));
            assertEquals(ids(e.unpublished()), List.of("m1", "m10", "m11"), "what failed, and what was not tried");
            assertEquals(e.published().size(), 9);
            assertEquals(e.unpublished().stream().filter(MessiMessage::hasUlid).count(), 3);
        }
        assertEquals(sqs.batches.size(), 3, "publish.attempts");
    }

    @Test
    public void thatASenderFaultIsNotSentAgain() {
        ScriptedSqs sqs = new ScriptedSqs(batch -> entry -> is(entry, "m0") ? failure(entry, true) : null);
        try (SQSMessiClient client = client(sqs); MessiProducer producer = client.topicOf("t").producer()) {
            MessiPartialPublishException e = expectThrows(MessiPartialPublishException.class, () -> producer.publish(messages(3)));
            assertEquals(ids(e.unpublished()), List.of("m0"));
        }
        assertEquals(sqs.batches.size(), 1);
    }

    @Test
    public void thatNothingPublishedIsNotAPartialPublish() {
        ScriptedSqs sqs = new ScriptedSqs(batch -> entry -> {
            throw (SqsException) SqsException.builder().statusCode(403).message("denied").build();
        });
        try (SQSMessiClient client = client(sqs); MessiProducer producer = client.topicOf("t").producer()) {
            MessiException e = expectThrows(MessiException.class, () -> producer.publish(messages(2)));
            assertEquals(e.getClass(), MessiException.class);
        }
        assertEquals(sqs.batches.size(), 1, "a refusal is not worth another attempt");
    }

    @Test
    public void thatAnUnavailableServiceIsTriedAgain() {
        ScriptedSqs sqs = new ScriptedSqs(batch -> entry -> {
            if (batch < 3) {
                throw (SqsException) SqsException.builder().statusCode(503).message("busy").build();
            }
            return null;
        });
        try (SQSMessiClient client = client(sqs); MessiProducer producer = client.topicOf("t").producer()) {
            producer.publish(messages(2));
        }
        assertEquals(sqs.batches.size(), 3);
        assertEquals(sqs.stored.size(), 2);
    }

    @Test
    public void thatAMessageTooLargeForSqsStopsTheWholeCall() {
        ScriptedSqs sqs = new ScriptedSqs(batch -> entry -> null);
        MessiMessage large = MessiMessage.newBuilder().setExternalId("x".repeat(1_100_000)).build();
        try (SQSMessiClient client = client(sqs); MessiProducer producer = client.topicOf("t").producer()) {
            expectThrows(IllegalArgumentException.class, () -> producer.publish(messages(1)[0], large));
        }
        assertEquals(sqs.batches.size(), 0);
    }

    @Test
    public void thatAFifoRetryKeepsItsDeduplicationIdAndCannotReorderAGroup() {
        ScriptedSqs sqs = new ScriptedSqs(batch -> entry -> batch == 1 && is(entry, "m0") ? failure(entry, false) : null);
        try (SQSMessiClient client = new SQSMessiClient(sqs,
                new SQSMessiSettings("", false, 30, 5, "-dlq", 1, 3, 1, 30_000, true, false));
             MessiProducer producer = client.topicOf("t").producer()) {
            MessiMessage[] messages = messages(3); // m0 and m2 in one group, m1 in another
            messages[1] = messages[1].toBuilder().setPartitionKey("other").build();
            producer.publish(messages);
            assertEquals(sqs.requests.stream().map(List::size).toList(), List.of(2, 1, 1), "m2 waits for m0");
            assertEquals(sqs.requests.get(1).get(0).messageDeduplicationId(),
                    sqs.requests.get(0).get(0).messageDeduplicationId());
            assertEquals(sqs.requests.get(0).stream().map(SendMessageBatchRequestEntry::messageGroupId).toList(),
                    List.of("messi", "other"));

            producer.publish(messages[0]);
            assertTrue(!sqs.requests.get(3).get(0).messageDeduplicationId()
                    .equals(sqs.requests.get(0).get(0).messageDeduplicationId()), "published again is stored again");
        }
    }
}
