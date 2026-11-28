package no.cantara.messi.avro;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.stream.Collectors;

/**
 * A store in memory, with places to break things.
 */
class MemoryAvroStore implements AvroStore {

    interface Fault {
        void at(String key) throws IOException, InterruptedException;
    }

    private final String location = "memory:" + UUID.randomUUID();
    final ConcurrentSkipListMap<String, byte[]> objects = new ConcurrentSkipListMap<>();
    volatile Fault beforeCreate = key -> {
    };
    volatile Fault afterCreate = key -> {
    };

    List<String> segments() {
        return objects.keySet().stream().filter(key -> key.contains("/segments/")).collect(Collectors.toList());
    }

    @Override
    public String location() {
        return location;
    }

    @Override
    public boolean exists(String key) {
        return objects.containsKey(key);
    }

    @Override
    public boolean createIfAbsent(String key, byte[] content) throws IOException {
        boolean segment = key.contains("/segments/"); // the faults are about segments, not the shard count
        if (segment) {
            run(beforeCreate, key);
        }
        byte[] present = objects.putIfAbsent(key, content.clone());
        if (segment) {
            run(afterCreate, key);
        }
        return present == null || Arrays.equals(present, content);
    }

    private static void run(Fault fault, String key) throws IOException {
        try {
            fault.at(key);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }

    @Override
    public Blob open(String key) {
        byte[] content = objects.get(key);
        if (content == null) {
            return null;
        }
        return new Blob() {
            @Override
            public long size() {
                return content.length;
            }

            @Override
            public byte[] read(long offset, int length) {
                return Arrays.copyOfRange(content, (int) offset, (int) offset + length);
            }
        };
    }

    @Override
    public byte[] get(String key) {
        byte[] content = objects.get(key);
        return content == null ? null : content.clone();
    }

    @Override
    public void put(String key, byte[] content) {
        objects.put(key, content.clone());
    }

    @Override
    public void delete(String key) {
        objects.remove(key);
    }

    @Override
    public List<String> list(String folder) {
        return objects.keySet().stream()
                .filter(key -> key.startsWith(folder) && key.indexOf('/', folder.length()) < 0)
                .map(key -> key.substring(folder.length()))
                .collect(Collectors.toList());
    }
}
