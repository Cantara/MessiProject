package no.cantara.messi.kinesis;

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
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.core.exception.AbortedException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.model.PutRecordsRequest;
import software.amazon.awssdk.services.kinesis.model.PutRecordsRequestEntry;
import software.amazon.awssdk.services.kinesis.model.PutRecordsResponse;
import software.amazon.awssdk.services.kinesis.model.PutRecordsResultEntry;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/**
 * Writes with {@code PutRecords}, within its limits, and sends again what Kinesis did not take, a bounded number of
 * times and with the same ULID. Because an answer can be lost after Kinesis stored a record, a message can arrive
 * twice.
 * <p>
 * The shard of a message is that of its partition key, see {@link KinesisSlice}; one without a key goes to shard 0.
 */
public class KinesisMessiProducer implements MessiProducer {

    private static final Logger log = LoggerFactory.getLogger(KinesisMessiProducer.class);

    static final int MAX_BATCH_RECORDS = 500;
    static final int MAX_BATCH_BYTES = 5 * 1024 * 1024;
    static final int MAX_RECORD_BYTES = 1024 * 1024;
    private static final String NO_KEY = "messi-no-key";

    private final KinesisClient kinesis;
    private final KinesisStream stream;
    private final String topic;
    private final KinesisMessiSettings settings;
    private final Consumer<KinesisMessiProducer> onClose;
    private final MessiSerialExecutor async;
    private volatile boolean closed;

    KinesisMessiProducer(KinesisClient kinesis, KinesisStream stream, String topic, KinesisMessiSettings settings,
                         Consumer<KinesisMessiProducer> onClose) {
        this.kinesis = kinesis;
        this.stream = stream;
        this.topic = topic;
        this.settings = settings;
        this.onClose = onClose;
        this.async = new MessiSerialExecutor("messi-kinesis-producer-" + topic);
    }

    private record Outgoing(MessiMessage message, PutRecordsRequestEntry entry, String orderKey, int size) {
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
        stream.publishLock.lock();
        try {
            List<Outgoing> outgoing = prepare(messages);
            int next = 0;
            List<Outgoing> published = new ArrayList<>();
            while (next < outgoing.size()) {
                List<Outgoing> batch = batch(outgoing, next);
                next += batch.size();
                List<Outgoing> pending = new ArrayList<>(batch);
                Throwable failure = sendBatch(pending, published);
                if (failure != null) {
                    pending.addAll(outgoing.subList(next, outgoing.size()));
                    fail(outgoing.size(), published, pending, failure);
                }
            }
        } finally {
            stream.publishLock.unlock();
        }
    }

    private void fail(int total, List<Outgoing> published, List<Outgoing> unpublished, Throwable failure) {
        if (published.isEmpty()) {
            throw new MessiException("Nothing was published to " + stream.name + ": " + failure.getMessage(), failure);
        }
        throw new MessiPartialPublishException(
                String.format("%d of %d messages were published to %s: %s", published.size(), total, stream.name,
                        failure.getMessage()),
                failure,
                published.stream().map(Outgoing::message).toList(),
                unpublished.stream().map(Outgoing::message).toList());
    }

    /**
     * Everything that can refuse a message happens before anything is sent.
     */
    private List<Outgoing> prepare(MessiMessage[] messages) {
        for (MessiMessage message : messages) {
            stream.ulids.validate(message);
            if (message.hasPartitionKey()) {
                String key = message.getPartitionKey();
                int length = key.codePointCount(0, key.length());
                if (length < 1 || length > 256) {
                    throw new IllegalArgumentException("A Kinesis partition key has 1 to 256 characters: " + length);
                }
            }
        }
        List<Outgoing> outgoing = new ArrayList<>(messages.length);
        for (MessiMessage message : messages) {
            MessiMessage identified = message.toBuilder()
                    .setUlid(MessiULIDUtils.toMessiUlid(stream.ulids.assign(message)))
                    .build();
            byte[] data = identified.toByteArray();
            String key = message.hasPartitionKey() ? message.getPartitionKey() : NO_KEY;
            int size = data.length + key.getBytes(StandardCharsets.UTF_8).length;
            if (size > MAX_RECORD_BYTES) {
                throw new IllegalArgumentException("A message of " + size + " bytes is larger than Kinesis takes ("
                        + MAX_RECORD_BYTES + "), external id: " + message.getExternalId());
            }
            String partitionKey = KinesisSlice.keyOf(message);
            PutRecordsRequestEntry entry = PutRecordsRequestEntry.builder()
                    .partitionKey(key)
                    .explicitHashKey(KinesisSlice.of(partitionKey, stream.shardCount()).hashKey(partitionKey).toString())
                    .data(SdkBytes.fromByteArrayUnsafe(data))
                    .build();
            outgoing.add(new Outgoing(identified, entry, message.hasPartitionKey() ? "k" + key : "", size));
        }
        return outgoing;
    }

    /**
     * The messages from {@code from} that go in one request.
     */
    private List<Outgoing> batch(List<Outgoing> outgoing, int from) {
        List<Outgoing> batch = new ArrayList<>();
        Set<String> keys = new HashSet<>();
        int bytes = 0;
        for (int i = from; i < outgoing.size() && batch.size() < MAX_BATCH_RECORDS; i++) {
            Outgoing next = outgoing.get(i);
            if (!batch.isEmpty() && bytes + next.size() > MAX_BATCH_BYTES) {
                break;
            }
            if (!keys.add(next.orderKey()) && !settings.batchSameKey()) {
                break;
            }
            bytes += next.size();
            batch.add(next);
        }
        return batch;
    }

    /**
     * @param pending the batch; what is left in it afterwards was not published
     * @return what kept some of it from being published, or null
     */
    private Throwable sendBatch(List<Outgoing> pending, List<Outgoing> published) {
        Throwable failure = null;
        for (int attempt = 1; !pending.isEmpty() && attempt <= settings.publishAttempts(); attempt++) {
            if (attempt > 1 && !pause(attempt - 1)) {
                return new InterruptedException("Interrupted while waiting to send again");
            }
            try {
                PutRecordsResponse response = kinesis.putRecords(PutRecordsRequest.builder()
                        .streamName(stream.name)
                        .records(pending.stream().map(Outgoing::entry).toList())
                        .build());
                List<PutRecordsResultEntry> results = response.records();
                List<Outgoing> failed = new ArrayList<>();
                for (int i = 0; i < pending.size(); i++) {
                    PutRecordsResultEntry result = results.get(i);
                    if (result.errorCode() == null) {
                        published.add(pending.get(i));
                    } else {
                        failed.add(pending.get(i));
                        failure = new MessiException("Kinesis did not take a record: " + result.errorCode() + " "
                                + result.errorMessage());
                    }
                }
                pending.clear();
                pending.addAll(failed);
                log.debug("Sent records to {}, attempt {}: {} left", stream.name, attempt, pending.size());
            } catch (AbortedException e) {
                Thread.currentThread().interrupt();
                return e;
            } catch (SdkException e) {
                failure = e;
                if (!worthAnotherAttempt(e)) {
                    return e;
                }
            }
        }
        return pending.isEmpty() ? null : failure;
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
