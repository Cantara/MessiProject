package no.cantara.messi.discard;

import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiClosedException;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Accepts everything and keeps nothing, alias {@code discard}. Consumers never receive a message.
 */
public class DiscardingMessiClient implements MessiClient {

    private final Set<DiscardingMessiTopic> topics = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    @Override
    public synchronized DiscardingMessiTopic topicOf(String name) {
        Objects.requireNonNull(name, "name");
        if (closed) {
            throw new MessiClosedException("The client is closed");
        }
        DiscardingMessiTopic topic = new DiscardingMessiTopic(this, name, topics::remove);
        topics.add(topic);
        return topic;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public synchronized void close() {
        closed = true;
        topics.forEach(DiscardingMessiTopic::close);
        topics.clear();
    }
}
