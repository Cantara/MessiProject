package no.cantara.messi.memory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * What a topic holds. It belongs to the client, and outlives the topic handles.
 */
class MemoryTopicData {

    final String name;
    final List<MemoryShardData> shards = new ArrayList<>();
    final Map<String, byte[]> metadata = new ConcurrentHashMap<>();

    MemoryTopicData(String name, int shardCount, long futureToleranceMillis) {
        this.name = name;
        for (int i = 0; i < shardCount; i++) {
            shards.add(new MemoryShardData(Integer.toString(i), futureToleranceMillis));
        }
    }
}
