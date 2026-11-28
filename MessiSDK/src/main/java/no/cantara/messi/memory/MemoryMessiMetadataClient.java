package no.cantara.messi.memory;

import no.cantara.messi.api.MessiMetadataClient;

import java.util.Set;

public class MemoryMessiMetadataClient implements MessiMetadataClient {

    private final MemoryTopicData data;

    MemoryMessiMetadataClient(MemoryTopicData data) {
        this.data = data;
    }

    @Override
    public String topic() {
        return data.name;
    }

    @Override
    public Set<String> keys() {
        return Set.copyOf(data.metadata.keySet());
    }

    @Override
    public byte[] get(String key) {
        byte[] value = data.metadata.get(key);
        return value == null ? null : value.clone();
    }

    @Override
    public MemoryMessiMetadataClient put(String key, byte[] value) {
        data.metadata.put(key, value.clone());
        return this;
    }

    @Override
    public MemoryMessiMetadataClient remove(String key) {
        data.metadata.remove(key);
        return this;
    }
}
