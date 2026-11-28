package no.cantara.messi.sqs;

import java.util.concurrent.ConcurrentHashMap;
import java.util.Set;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClosedException;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Topics as standard SQS queues: at-least-once delivery to competing consumers, in no promised order.
 */
public class SQSMessiClient implements MessiClient {

    final SqsClient sqs;
    final SQSMessiSettings settings;
    private final Map<String, SQSMessiTopic> topics = new HashMap<>();
    private final Map<String, SQSQueue> queues = new HashMap<>();
    private final ExecutorService acknowledgements;
    private final Set<CompletableFuture<Void>> unacknowledged = ConcurrentHashMap.newKeySet();
    private final ExecutorService receives;
    private volatile boolean closed;
    private volatile boolean released; // the SQS client is gone

    /**
     * @param sqs closed together with the client
     */
    public SQSMessiClient(SqsClient sqs, SQSMessiSettings settings) {
        this.sqs = Objects.requireNonNull(sqs);
        this.settings = Objects.requireNonNull(settings);
        AtomicInteger threads = new AtomicInteger();
        this.acknowledgements = Executors.newFixedThreadPool(4, task -> {
            Thread thread = new Thread(task, "messi-sqs-ack-" + threads.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
        this.receives = Executors.newCachedThreadPool(task -> {
            Thread thread = new Thread(task, "messi-sqs-receive-" + threads.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
    }

    void receive(Runnable poll) {
        try {
            receives.execute(poll);
        } catch (RejectedExecutionException e) {
            throw new MessiClosedException("The client is closed");
        }
    }

    @Override
    public synchronized SQSMessiTopic topicOf(String name) {
        Objects.requireNonNull(name, "name");
        if (closed) {
            throw new MessiClosedException("The client is closed");
        }
        SQSMessiTopic topic = topics.get(name);
        if (topic == null || topic.isClosed()) {
            topic = new SQSMessiTopic(this, name);
            topics.put(name, topic);
        }
        return topic;
    }

    SQSQueue queue(String topic) {
        synchronized (queues) {
            return queues.computeIfAbsent(topic, name -> new SQSQueue(sqs, settings, name));
        }
    }

    /**
     * Messages can be acknowledged until the client has finished closing.
     */
    void requireNotReleased() {
        if (released) {
            throw new MessiClosedException("The client is closed");
        }
    }

    CompletableFuture<Void> async(Runnable task) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        unacknowledged.add(future);
        future.whenComplete((v, t) -> unacknowledged.remove(future));
        try {
            acknowledgements.execute(() -> {
                try {
                    task.run();
                    future.complete(null);
                } catch (Throwable t) {
                    future.completeExceptionally(t);
                }
            });
        } catch (RejectedExecutionException e) {
            future.completeExceptionally(new MessiClosedException("The client is closed"));
        }
        return future;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        Map<String, SQSMessiTopic> toClose;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            toClose = new HashMap<>(topics);
            topics.clear();
        }
        toClose.values().forEach(SQSMessiTopic::beginClose); // so that long polls are waited for together
        toClose.values().forEach(SQSMessiTopic::close);
        receives.shutdown();
        acknowledgements.shutdown(); // those already asked for are done before the client goes
        try {
            if (!acknowledgements.awaitTermination(30, TimeUnit.SECONDS)) {
                acknowledgements.shutdownNow();
            }
        } catch (InterruptedException e) {
            acknowledgements.shutdownNow();
            Thread.currentThread().interrupt();
        }
        // those that did not get their turn must not be waited for for ever
        unacknowledged.forEach(future -> future.completeExceptionally(
                new MessiClosedException("The client closed before the message was acknowledged")));
        released = true;
        sqs.close();
    }
}
