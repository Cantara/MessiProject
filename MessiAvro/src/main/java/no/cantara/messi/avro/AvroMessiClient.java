package no.cantara.messi.avro;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.CountDownLatch;
import java.util.Set;
import java.util.HashSet;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A client of the Avro engine over an {@link AvroStore}. The filesystem, S3 and GCS providers are this client with
 * their own store.
 * <p>
 * Messages published through a client are readable once their window is uploaded: at the latest after
 * {@code avro-file.max.seconds}, and when the producer is closed.
 */
public class AvroMessiClient implements MessiClient {

    private final AvroStore store;
    private final AvroSettings settings;
    private final String technology;

    private final Map<String, AvroMessiTopic> topics = new HashMap<>(); // guarded by this
    private final Map<String, AvroShardLog> logs = new ConcurrentHashMap<>();
    private final Map<String, WriterSlot> writers = new ConcurrentHashMap<>();
    private final Map<String, Integer> shardCounts = new ConcurrentHashMap<>(); // as stored, so never changing
    private final ScheduledThreadPoolExecutor scheduler;
    private final ExecutorService executor;
    private final Object uploads = new Object();
    private long generation; // guarded by uploads
    private volatile boolean closed;
    private final Set<AvroMessiProducer> producing = new HashSet<>(); // not yet released; guarded by itself
    private final CountDownLatch closeFinished = new CountDownLatch(1);

    private static final class WriterSlot {
        AvroShardWriter writer; // guarded by this
        int users; // of the current writer
        final Map<AvroShardWriter, Integer> replaced = new HashMap<>(); // failed writers still held by producers
    }

    /**
     * @param technology what the provider writes in {@code MessiProvider.technology}
     */
    public AvroMessiClient(AvroStore store, AvroSettings settings, String technology) {
        this.store = Objects.requireNonNull(store);
        this.settings = Objects.requireNonNull(settings);
        this.technology = Objects.requireNonNull(technology);
        this.scheduler = new ScheduledThreadPoolExecutor(1, daemonThreads("messi-" + technology + "-timer-"));
        this.scheduler.setRemoveOnCancelPolicy(true);
        this.executor = Executors.newCachedThreadPool(daemonThreads("messi-" + technology + "-upload-"));
    }

    private static ThreadFactory daemonThreads(String prefix) {
        AtomicInteger next = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, prefix + next.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    @Override
    public synchronized AvroMessiTopic topicOf(String name) {
        Objects.requireNonNull(name, "name");
        requireOpen();
        AvroMessiTopic topic = topics.get(name);
        if (topic == null || topic.isClosed()) {
            AvroLayout.topicFolder(name); // refuses a name that cannot be stored
            topic = new AvroMessiTopic(this, name);
            topics.put(name, topic);
        }
        return topic;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    /**
     * Close every topic, uploading what their producers have buffered, and then the store.
     */
    @Override
    public void close() {
        List<AvroMessiTopic> open;
        boolean first;
        synchronized (this) {
            first = !closed;
            closed = true;
            open = new ArrayList<>(topics.values());
            topics.clear();
        }
        if (!first) {
            awaitClosed();
            return;
        }
        try {
            closeAll(open);
        } finally {
            closeFinished.countDown();
        }
    }

    private void closeAll(List<AvroMessiTopic> open) {
        RuntimeException problem = null;
        for (AvroMessiTopic topic : open) {
            try {
                topic.close();
            } catch (RuntimeException e) {
                problem = collect(problem, e);
            }
        }
        try {
            awaitReleased(); // of topics that were closed or replaced while their producers were closing
        } catch (MessiException e) {
            problem = collect(problem, e);
        }
        scheduler.shutdownNow();
        executor.shutdown();
        wake();
        try {
            store.close();
        } catch (Exception e) {
            problem = collect(problem, new MessiException("Closing the store failed", e));
        }
        if (problem != null) {
            throw problem;
        }
    }

    void opened(AvroMessiProducer producer) {
        synchronized (producing) {
            producing.add(producer);
        }
    }

    void released(AvroMessiProducer producer) {
        synchronized (producing) {
            producing.remove(producer);
            producing.notifyAll();
        }
    }

    long closeWaitNanos() {
        return TimeUnit.SECONDS.toNanos(2L * settings.closeTimeoutSeconds() + 5);
    }

    private void awaitReleased() {
        long end = System.nanoTime() + closeWaitNanos();
        synchronized (producing) {
            while (!producing.isEmpty()) {
                long left = end - System.nanoTime();
                if (left <= 0) {
                    throw new MessiException("Producers are still closing");
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(producing, left);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new MessiException("Interrupted while producers closed", e);
                }
            }
        }
    }

    private void awaitClosed() {
        try {
            if (!closeFinished.await(closeWaitNanos(), TimeUnit.NANOSECONDS)) {
                throw new MessiException("The client is still closing");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MessiException("Interrupted while the client closed", e);
        }
    }

    static RuntimeException collect(RuntimeException first, RuntimeException next) {
        if (first == null) {
            return next;
        }
        if (first != next) {
            first.addSuppressed(next);
        }
        return first;
    }

    void requireOpen() {
        if (closed) {
            throw new MessiClosedException("The client is closed");
        }
    }

    AvroStore store() {
        return store;
    }

    AvroSettings settings() {
        return settings;
    }

    String technology() {
        return technology;
    }

    ScheduledExecutorService scheduler() {
        return scheduler;
    }

    ExecutorService executor() {
        return executor;
    }

    /**
     * The number of shards, for reading: what the topic was created with, or what this client would create it with.
     * Nothing is written.
     */
    int shardCount(String topic) {
        Integer known = shardCounts.get(topic);
        if (known != null) {
            return known;
        }
        try {
            Integer stored = storedShardCount(topic);
            if (stored == null) {
                if (!store.exists(AvroLayout.segmentKey(topic, "0", 0))) {
                    return settings.shardCount(); // not created yet
                }
                // a writer stores the count before its first segment, so look again before calling it a 1.0 topic
                stored = storedShardCount(topic);
                if (stored == null) {
                    return 1;
                }
            }
            shardCounts.put(topic, stored);
            return stored;
        } catch (IOException e) {
            throw new MessiException("Reading the shard count of topic " + topic + " failed", e);
        }
    }

    /**
     * The number of shards, for writing: stored first if the topic has none.
     */
    int createTopic(String topic) {
        Integer known = shardCounts.get(topic);
        if (known != null) {
            return known;
        }
        try {
            Integer stored = storedShardCount(topic);
            if (stored == null) {
                // a topic with data and no count is one of 1.0, with one shard
                int count = store.exists(AvroLayout.segmentKey(topic, "0", 0)) ? 1 : settings.shardCount();
                boolean created = store.createIfAbsent(AvroLayout.shardCountKey(topic),
                        Integer.toString(count).getBytes(StandardCharsets.US_ASCII));
                stored = created ? Integer.valueOf(count) : storedShardCount(topic);
                if (stored == null) {
                    throw new MessiException("The shard count of topic " + topic + " could not be stored");
                }
            }
            shardCounts.put(topic, stored);
            return stored;
        } catch (IOException e) {
            throw new MessiException("Creating topic " + topic + " failed", e);
        }
    }

    private Integer storedShardCount(String topic) throws IOException {
        byte[] content = store.get(AvroLayout.shardCountKey(topic));
        if (content == null) {
            return null;
        }
        String text = new String(content, StandardCharsets.US_ASCII);
        if (!text.matches("[1-9][0-9]{0,3}")) {
            throw new MessiException("The shard count of topic " + topic + " is damaged: " + text);
        }
        return Integer.valueOf(text);
    }

    AvroShardLog logOf(String topic, String shardId) {
        return logs.computeIfAbsent(AvroLayout.topicFolder(topic) + "/" + shardId,
                key -> new AvroShardLog(store, topic, shardId));
    }

    /**
     * The writer of a shard, shared by all producers of this client. A failed writer is replaced: the new one starts
     * from the shard's end and recovers what the failed one left.
     */
    AvroShardWriter acquireWriter(String topic, String shardId) {
        WriterSlot slot = writers.computeIfAbsent(AvroLayout.topicFolder(topic) + "/" + shardId, key -> new WriterSlot());
        synchronized (slot) {
            if (slot.writer != null && slot.writer.failed()) {
                closeQuietly(slot.writer); // releases the folder
                slot.replaced.put(slot.writer, slot.users);
                slot.writer = null;
                slot.users = 0;
            }
            if (slot.writer == null) {
                slot.writer = AvroShardWriter.start(this, topic, shardId);
            }
            slot.users++;
            return slot.writer;
        }
    }

    /**
     * Upload what the writer holds, and close it if no other producer uses it.
     *
     * @throws MessiException if not everything was uploaded
     */
    void releaseWriter(AvroShardWriter writer) {
        WriterSlot slot = writers.get(AvroLayout.topicFolder(writer.topic()) + "/" + writer.shardId());
        synchronized (slot) {
            if (slot.writer != writer) {
                slot.replaced.computeIfPresent(writer, (w, users) -> users > 1 ? users - 1 : null);
                writer.flushForClose(); // closed already: reports what its caller has not seen
                return;
            }
            if (--slot.users == 0) {
                slot.writer = null;
                writer.close();
                return;
            }
        }
        writer.flushForClose();
    }

    private static void closeQuietly(AvroShardWriter writer) {
        try {
            writer.close();
        } catch (MessiException e) {
            // the producers that hold it report it
        }
    }

    long generation() {
        synchronized (uploads) {
            return generation;
        }
    }

    /**
     * Wait until something is uploaded through this client or a consumer is closed, at most the given time.
     */
    void awaitUpload(long seen, long millis) throws InterruptedException {
        synchronized (uploads) {
            if (generation == seen && millis > 0) {
                uploads.wait(millis);
            }
        }
    }

    void wake() {
        synchronized (uploads) {
            generation++;
            uploads.notifyAll();
        }
    }
}
