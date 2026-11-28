package no.cantara.messi.sqs;

import java.util.concurrent.TimeoutException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Set;
import com.google.protobuf.InvalidProtocolBufferException;
import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiQueuingAsyncMessageHandle;
import no.cantara.messi.api.MessiQueuingConsumer;
import no.cantara.messi.api.MessiQueuingMessageHandle;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiSerialExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Receives one message at a time, on another thread than the caller's, so that closing and interrupting work while a
 * long poll is under way. {@code receive} has a thread of its own for each call, so that it keeps its timeout while a
 * {@code receiveAsync} waits. A message that arrives for a receive that was given up is made visible again at once.
 * <p>
 * A body that is not a Messi message is not delivered and not deleted: SQS offers it again until the redrive policy of
 * the queue moves it to the dead-letter queue.
 */
public class SQSMessiQueuingConsumer implements MessiQueuingConsumer {

    private static final Logger log = LoggerFactory.getLogger(SQSMessiQueuingConsumer.class);

    private static final long SHORT_POLL_PAUSE_MILLIS = 100;
    private static final long ROUNDING_NANOS = TimeUnit.MILLISECONDS.toNanos(50);
    private static final long LONGEST_WAIT_NANOS = TimeUnit.DAYS.toNanos(1); // of one calculation, to not overflow

    private final SqsClient sqs;
    private final String queueUrl;
    private final SQSMessiShard shard;
    private final SQSMessiSettings settings;
    private final Consumer<SQSMessiQueuingConsumer> onClose;
    private final MessiSerialExecutor receiver;
    private final Set<CompletableFuture<Received>> waiting = ConcurrentHashMap.newKeySet(); // of receive
    private final Set<CompletableFuture<Void>> polls = ConcurrentHashMap.newKeySet(); // of receive, until they end
    private volatile boolean closed;

    SQSMessiQueuingConsumer(SqsClient sqs, String queueUrl, SQSMessiShard shard, SQSMessiSettings settings,
                            Consumer<SQSMessiQueuingConsumer> onClose) {
        this.sqs = sqs;
        this.queueUrl = queueUrl;
        this.shard = shard;
        this.settings = settings;
        this.onClose = onClose;
        this.receiver = new MessiSerialExecutor("messi-sqs-consumer-" + shard.topic().name());
    }

    private record Received(MessiMessage message, String receiptHandle) {
    }

    @Override
    public String topic() {
        return shard.topic().name();
    }

    @Override
    public MessiQueuingMessageHandle receive(int timeout, TimeUnit unit) throws InterruptedException, MessiClosedException {
        requireOpen();
        long deadline = System.nanoTime() + unit.toNanos(Math.max(0, timeout)); // compared by difference: may wrap
        CompletableFuture<Received> future = pollFor(deadline);
        try {
            Received received = future.get();
            return received == null ? null : new Handle(received);
        } catch (InterruptedException e) {
            if (!future.cancel(false) && !future.isCompletedExceptionally()) {
                Received arrived = future.join();
                if (arrived != null) {
                    giveBack(arrived);
                }
            }
            throw e;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException cause) {
                throw cause;
            }
            throw new MessiException("Receiving from " + queueUrl + " failed", e.getCause());
        }
    }

    private CompletableFuture<Received> pollFor(long deadline) {
        CompletableFuture<Received> future = new CompletableFuture<>();
        CompletableFuture<Void> ended = new CompletableFuture<>();
        waiting.add(future);
        polls.add(ended);
        if (closed) {
            future.completeExceptionally(new MessiClosedException("The consumer of topic " + topic() + " was closed"));
        }
        shard.topic().client().receive(() -> {
            try {
                if (!future.isDone()) {
                    Received received = poll(deadline, future::isDone);
                    if (!future.complete(received) && received != null) {
                        giveBack(received);
                    }
                }
            } catch (Throwable t) {
                future.completeExceptionally(t);
            } finally {
                waiting.remove(future);
                polls.remove(ended);
                ended.complete(null);
            }
        });
        return future;
    }

    @Override
    public CompletableFuture<? extends MessiQueuingAsyncMessageHandle> receiveAsync() {
        return receiver.submit(stop -> {
            while (!stop.getAsBoolean()) {
                Received received = poll(System.nanoTime() + TimeUnit.SECONDS.toNanos(settings.longPollSeconds()), stop);
                if (received != null) {
                    return new AsyncHandle(received);
                }
            }
            return null;
        }, (AsyncHandle handle) -> giveBack(handle.received));
    }

    /**
     * At least one request, then more until a message arrives, the deadline passes or nobody waits any longer.
     */
    private Received poll(long deadline, BooleanSupplier stop) throws InterruptedException {
        do {
            List<Message> messages = request(waitSeconds(deadline - System.nanoTime()));
            for (Message message : messages) {
                try {
                    return new Received(SQSMessageCodec.message(message), message.receiptHandle());
                } catch (InvalidProtocolBufferException e) {
                    log.warn("Message {} of {} is not a Messi message and is left for the redrive policy: {}",
                            message.messageId(), queueUrl, e.getMessage());
                }
            }
            long remaining = deadline - System.nanoTime();
            if (messages.isEmpty() && remaining > 0 && waitSeconds(remaining) == 0) {
                Thread.sleep(Math.min(SHORT_POLL_PAUSE_MILLIS, TimeUnit.NANOSECONDS.toMillis(remaining) + 1));
            }
        } while (!stop.getAsBoolean() && deadline - System.nanoTime() > 0);
        return null;
    }

    /**
     * SQS waits whole seconds: round down, but count a second that has all but a moment left. Less than that is covered
     * with short polls.
     */
    private int waitSeconds(long remainingNanos) {
        long seconds = TimeUnit.NANOSECONDS.toSeconds(
                Math.max(0, Math.min(remainingNanos, LONGEST_WAIT_NANOS)) + ROUNDING_NANOS);
        return (int) Math.min(settings.longPollSeconds(), seconds);
    }

    private List<Message> request(int waitSeconds) {
        try {
            return sqs.receiveMessage(request -> request.queueUrl(queueUrl)
                    .maxNumberOfMessages(1)
                    .waitTimeSeconds(waitSeconds)
                    .messageAttributeNames(SQSMessageCodec.PUBLISHED_AT)
                    .messageSystemAttributeNames(MessageSystemAttributeName.SENT_TIMESTAMP)).messages();
        } catch (SdkException e) {
            throw new MessiException("Receiving from " + queueUrl + " failed: " + e.getMessage(), e);
        }
    }

    private void giveBack(Received received) {
        try {
            sqs.changeMessageVisibility(request -> request.queueUrl(queueUrl)
                    .receiptHandle(received.receiptHandle())
                    .visibilityTimeout(0));
        } catch (SdkException e) {
            log.warn("A message nobody waited for stays hidden for the visibility timeout of {}: {}", queueUrl, e.getMessage());
        }
    }

    private void acknowledge(String receiptHandle) {
        shard.topic().client().requireNotReleased();
        try {
            sqs.deleteMessage(request -> request.queueUrl(queueUrl).receiptHandle(receiptHandle));
        } catch (SdkException e) {
            throw new MessiException("Acknowledging a message of " + queueUrl + " failed: " + e.getMessage(), e);
        }
    }

    private void requireOpen() {
        if (closed) {
            throw new MessiClosedException("The consumer of topic " + topic() + " is closed");
        }
    }

    @Override
    public SQSMessiShard shard() {
        return shard;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    /**
     * Fail what waits for a message and start no new long poll, without waiting for those under way.
     */
    void beginClose() {
        closed = true;
        waiting.forEach(future -> future.completeExceptionally(
                new MessiClosedException("The consumer of topic " + topic() + " was closed")));
        receiver.cancel();
    }

    /**
     * Waits for the long polls under way, so that a message one of them gets is given back and not left hidden.
     */
    @Override
    public void close() {
        beginClose();
        long patience = settings.longPollSeconds() + 10L;
        receiver.cancelAndClose(patience, TimeUnit.SECONDS);
        try {
            CompletableFuture.allOf(polls.toArray(new CompletableFuture<?>[0])).get(patience, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException e) {
            log.warn("A long poll of {} did not end in time", queueUrl, e);
        }
        onClose.accept(this);
    }

    private final class Handle implements MessiQueuingMessageHandle {
        private final Received received;

        private Handle(Received received) {
            this.received = received;
        }

        @Override
        public MessiMessage message() {
            return received.message();
        }

        @Override
        public void ack() {
            acknowledge(received.receiptHandle());
        }
    }

    private final class AsyncHandle implements MessiQueuingAsyncMessageHandle {
        private final Received received;

        private AsyncHandle(Received received) {
            this.received = received;
        }

        @Override
        public MessiMessage message() {
            return received.message();
        }

        @Override
        public CompletableFuture<Void> ack() {
            return shard.topic().client().async(() -> acknowledge(received.receiptHandle()));
        }
    }
}
