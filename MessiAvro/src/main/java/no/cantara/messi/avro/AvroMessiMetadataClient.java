package no.cantara.messi.avro;

import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiMetadataClient;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Metadata as one object per key in the store. A key is at most 127 bytes in UTF-8.
 */
public class AvroMessiMetadataClient implements MessiMetadataClient {

    private final AvroMessiClient client;
    private final String topic;
    private final String folder;

    AvroMessiMetadataClient(AvroMessiClient client, String topic) {
        this.client = client;
        this.topic = topic;
        this.folder = AvroLayout.metadataFolder(topic);
    }

    @Override
    public String topic() {
        return topic;
    }

    @Override
    public Set<String> keys() {
        client.requireOpen();
        try {
            Set<String> keys = new LinkedHashSet<>();
            for (String name : client.store().list(folder)) {
                String key = AvroLayout.metadataKey(name);
                if (key != null) {
                    keys.add(key);
                }
            }
            return keys;
        } catch (IOException e) {
            throw new MessiException("Listing the metadata of topic " + topic + " failed", e);
        }
    }

    @Override
    public byte[] get(String key) {
        String name = nameOf(key);
        try {
            return client.store().get(folder + name);
        } catch (IOException e) {
            throw new MessiException("Reading metadata of topic " + topic + " failed: " + key, e);
        }
    }

    @Override
    public MessiMetadataClient put(String key, byte[] value) {
        String name = nameOf(key);
        Objects.requireNonNull(value, "value");
        try {
            client.store().put(folder + name, value.clone());
            return this;
        } catch (IOException e) {
            throw new MessiException("Writing metadata of topic " + topic + " failed: " + key, e);
        }
    }

    @Override
    public MessiMetadataClient remove(String key) {
        String name = nameOf(key);
        try {
            client.store().delete(folder + name);
            return this;
        } catch (IOException e) {
            throw new MessiException("Removing metadata of topic " + topic + " failed: " + key, e);
        }
    }

    private String nameOf(String key) {
        Objects.requireNonNull(key, "key");
        client.requireOpen();
        return AvroLayout.metadataName(key);
    }
}
