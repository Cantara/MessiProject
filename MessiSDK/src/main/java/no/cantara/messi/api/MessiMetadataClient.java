package no.cantara.messi.api;

import java.util.Set;

/**
 * A small key/value store that belongs to a topic, for checkpoints and other state of applications. Thread-safe.
 * What is put is visible to every client of the same provider and configuration.
 */
public interface MessiMetadataClient {

    /**
     * @return the name of the topic.
     */
    String topic();

    /**
     * @return the keys that have a value.
     */
    Set<String> keys();

    /**
     * @return the value of the key, or {@code null} if it has none. The array is the caller's own copy.
     */
    byte[] get(String key);

    /**
     * @return this metadata client.
     */
    MessiMetadataClient put(String key, byte[] value);

    /**
     * Removing a key without a value does nothing.
     *
     * @return this metadata client.
     */
    MessiMetadataClient remove(String key);
}
