package no.cantara.messi.sqs;

import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiPartialPublishException;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiMessages;
import no.cantara.messi.spi.MessiSerialExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.AbortedException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchResultEntry;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Set;
import java.util.UUID;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/**
 * Sends in batches within the limits of SQS. A message that SQS could not take is sent again, with the same ULID, a
 * bounded number of times. Because an answer can be lost after SQS stored a message, a message can arrive twice.
 * <p>
 * On a FIFO queue the message group is the ordering group of the message, else its partition key, else one group for
 * the rest. A deduplication id of its own per message and publish call lets SQS drop the copy that a repeated request
 * would make, while publishing the same message again still stores it again.
 */
public class SQSMessiProducer implements MessiProducer {

    private static final Logger log = LoggerFactory.getLogger(SQSMessiProducer.class);

    static final int MAX_BATCH_ENTRIES = 10;
    static final int MAX_BATCH_BYTES = 256 * 1024; // a larger message is sent in a batch of its own
    static final int MAX_MESSAGE_BYTES = 1024 * 1024;

    private final SqsClient sqs;
    private final SQSQueue queue;
    private final String queueUrl;
    private final String topic;
    private final SQSMessiSettings settings;
    private final Consumer<SQSMessiProducer> onClose;
    private final MessiSerialExecutor async;
    private volatile boolean closed;

    SQSMessiProducer(SqsClient sqs, SQSQueue queue, String topic, SQSMessiSettings settings, Consumer<SQSMessiProducer> onClose) {
        this.sqs = sqs;
        this.queue = queue;
        this.queueUrl = queue.url();
        this.topic = topic;
        this.settings = settings;
        this.onClose = onClose;
        this.async = new MessiSerialExecutor("messi-sqs-producer-" + topic);
    }

    /**
     * @param group           the message group on a FIFO queue, else null
     * @param deduplicationId as above
     */
    private record Outgoing(MessiMessage message, String body, MessageAttributeValue publishedAt, int size,
                            String group, String deduplicationId) {
    }

    @Override
    public String topic() {
        return topic;
    }

    @Override
    public void publish(MessiMessage... messages) throws MessiClosedException {
        requireOpen();
        MessiMessages.requireNonNull(messages);
        try {
            async.awaitSubmitted();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MessiException("Interrupted while waiting for publishAsync", e);
        }
        send(messages);
    }

    @Override
    public CompletableFuture<Void> publishAsync(MessiMessage... messages) {
        requireOpen();
        MessiMessages.requireNonNull(messages);
        MessiMessage[] accepted = messages.clone();
        return async.submit(stop -> {
            send(accepted);
            return null;
        }, null);
    }

    private void requireOpen() {
        if (closed) {
            throw new MessiClosedException("The producer of topic " + topic + " is closed");
        }
    }

    private void send(MessiMessage[] messages) {
        List<Outgoing> outgoing = prepare(messages);
        List<Outgoing> published = new ArrayList<>();
        List<Outgoing> unpublished = new ArrayList<>();
        Throwable failure = null;
        int next = 0;
        while (next < outgoing.size() && failure == null) {
            List<Outgoing> batch = new ArrayList<>();
            Set<String> groups = new HashSet<>();
            int bytes = 0;
            while (next < outgoing.size() && batch.size() < MAX_BATCH_ENTRIES
                    && (batch.isEmpty() || bytes + outgoing.get(next).size() <= MAX_BATCH_BYTES)) {
                String group = outgoing.get(next).group();
                if (group != null && !groups.add(group) && !settings.batchSameGroup()) {
                    break;
                }
                bytes += outgoing.get(next).size();
                batch.add(outgoing.get(next++));
            }
            failure = sendBatch(batch, published, unpublished);
        }
        if (failure == null) {
            return;
        }
        unpublished.addAll(outgoing.subList(next, outgoing.size()));
        if (published.isEmpty()) {
            throw new MessiException("Nothing was published to " + queue.name() + ": " + failure.getMessage(), failure);
        }
        throw new MessiPartialPublishException(
                String.format("%d of %d messages were published to %s: %s", published.size(), outgoing.size(),
                        queue.name(), failure.getMessage()),
                failure, messagesOf(published), messagesOf(unpublished));
    }

    private static List<MessiMessage> messagesOf(List<Outgoing> outgoing) {
        return outgoing.stream().map(Outgoing::message).toList();
    }

    /**
     * Everything that can refuse a message happens before anything is sent.
     */
    private List<Outgoing> prepare(MessiMessage[] messages) {
        for (MessiMessage message : messages) {
            queue.ulids.validate(message);
        }
        MessageAttributeValue publishedAt = SQSMessageCodec.publishedAt(Instant.now());
        List<Outgoing> outgoing = new ArrayList<>(messages.length);
        for (MessiMessage message : messages) {
            MessiMessage identified = message.toBuilder()
                    .setUlid(MessiULIDUtils.toMessiUlid(queue.ulids.assign(message)))
                    .build();
            String body = SQSMessageCodec.body(identified);
            int size = SQSMessageCodec.size(body, publishedAt);
            if (size > MAX_MESSAGE_BYTES) {
                throw new IllegalArgumentException("A message of " + size + " bytes is larger than SQS takes ("
                        + MAX_MESSAGE_BYTES + "), external id: " + message.getExternalId());
            }
            outgoing.add(new Outgoing(identified, body, publishedAt, size,
                    settings.fifo() ? messageGroup(identified) : null,
                    settings.fifo() ? UUID.randomUUID().toString() : null));
        }
        return outgoing;
    }

    /**
     * @return what kept some of the batch from being published, or null
     */
    private Throwable sendBatch(List<Outgoing> batch, List<Outgoing> published, List<Outgoing> unpublished) {
        Map<String, Outgoing> pending = new LinkedHashMap<>();
        for (int i = 0; i < batch.size(); i++) {
            pending.put(Integer.toString(i), batch.get(i));
        }
        List<Outgoing> refused = new ArrayList<>();
        Throwable failure = null;
        for (int attempt = 1; !pending.isEmpty() && attempt <= settings.publishAttempts(); attempt++) {
            if (attempt > 1 && !pause(attempt - 1)) {
                failure = new InterruptedException("Interrupted while waiting to send again");
                break;
            }
            try {
                SendMessageBatchResponse response = sqs.sendMessageBatch(request -> request.queueUrl(queueUrl)
                        .entries(entries(pending)));
                for (SendMessageBatchResultEntry sent : response.successful()) {
                    published.add(pending.remove(sent.id()));
                }
                for (BatchResultErrorEntry error : response.failed()) {
                    failure = new MessiException("SQS did not take a message: " + error.code() + " " + error.message());
                    if (Boolean.TRUE.equals(error.senderFault())) {
                        refused.add(pending.remove(error.id()));
                    }
                }
                log.debug("Sent a batch to {}, attempt {}: {} left, {} refused", queue.name(), attempt, pending.size(), refused.size());
            } catch (AbortedException e) {
                Thread.currentThread().interrupt();
                failure = e;
                break;
            } catch (SdkException e) {
                failure = e;
                if (!worthAnotherAttempt(e)) {
                    break;
                }
            }
        }
        if (pending.isEmpty() && refused.isEmpty()) {
            return null;
        }
        unpublished.addAll(refused);
        unpublished.addAll(pending.values());
        return failure != null ? failure : new MessiException("SQS did not answer for all messages of a batch");
    }

    /**
     * SQS takes at most 128 visible ASCII characters; another name is replaced by its digest, which keeps its messages
     * together all the same.
     */
    static String messageGroup(MessiMessage message) {
        String group = message.hasOrdering() && !message.getOrdering().getGroup().isEmpty()
                ? message.getOrdering().getGroup()
                : message.hasPartitionKey() && !message.getPartitionKey().isEmpty() ? message.getPartitionKey() : "messi";
        if (group.matches("[!-~]{1,128}")) {
            return group;
        }
        try {
            return "sha256-" + HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(group.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static List<SendMessageBatchRequestEntry> entries(Map<String, Outgoing> pending) {
        return pending.entrySet().stream()
                .map(entry -> SendMessageBatchRequestEntry.builder()
                        .id(entry.getKey())
                        .messageBody(entry.getValue().body())
                        .messageAttributes(Map.of(SQSMessageCodec.PUBLISHED_AT, entry.getValue().publishedAt()))
                        .messageGroupId(entry.getValue().group())
                        .messageDeduplicationId(entry.getValue().deduplicationId())
                        .build())
                .toList();
    }

    private static boolean worthAnotherAttempt(SdkException e) {
        if (e instanceof AwsServiceException service) {
            return service.isThrottlingException() || service.statusCode() >= 500;
        }
        return e instanceof SdkClientException; // the network
    }

    private boolean pause(int attemptsMade) {
        try {
            Thread.sleep(Math.min(5_000, settings.publishBackoffMillis() << Math.min(attemptsMade - 1, 16)));
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        closed = true;
        async.drainAndClose();
        onClose.accept(this);
    }
}
