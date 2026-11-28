package no.cantara.messi.kinesis;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClosedException;
import software.amazon.awssdk.services.kinesis.KinesisClient;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Topics as Kinesis data streams, one each.
 */
public class KinesisMessiClient implements MessiClient {

    final KinesisClient kinesis;
    final KinesisMessiSettings settings;
    private final Map<String, KinesisMessiTopic> topics = new HashMap<>();
    private final Map<String, KinesisStream> streams = new ConcurrentHashMap<>();
    private volatile boolean closed;

    /**
     * @param kinesis closed together with the client
     */
    public KinesisMessiClient(KinesisClient kinesis, KinesisMessiSettings settings) {
        this.kinesis = Objects.requireNonNull(kinesis);
        this.settings = Objects.requireNonNull(settings);
    }

    @Override
    public synchronized KinesisMessiTopic topicOf(String name) {
        Objects.requireNonNull(name, "name");
        if (closed) {
            throw new MessiClosedException("The client is closed");
        }
        KinesisMessiTopic topic = topics.get(name);
        if (topic == null || topic.isClosed()) {
            topic = new KinesisMessiTopic(this, name);
            topics.put(name, topic);
        }
        return topic;
    }

    KinesisStream stream(String topic) {
        return streams.computeIfAbsent(topic, name -> new KinesisStream(kinesis, settings, name));
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        Map<String, KinesisMessiTopic> toClose;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            toClose = new HashMap<>(topics);
            topics.clear();
        }
        toClose.values().forEach(KinesisMessiTopic::close);
        kinesis.close();
    }
}
