package no.cantara.messi.api;

import org.testng.annotations.Test;

import java.util.Map;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

public class MessiTopicCheckpointTest {

    @Test
    public void thatAnyShardIdAndCheckpointSurviveTheString() {
        Map<String, String> shards = Map.of("0", "{\"a\":\"b;c=d&e\"}", "shardId-000000000001", "", "x;y=z %", "ø 漢");
        MessiTopicCheckpoint checkpoint = MessiTopicCheckpoint.of(shards);
        assertEquals(MessiTopicCheckpoint.parse(checkpoint.checkpoint()), checkpoint);
        assertEquals(MessiTopicCheckpoint.parse(checkpoint.checkpoint()).shards(), shards);
    }

    @Test
    public void thatItIsImmutable() {
        MessiTopicCheckpoint empty = MessiTopicCheckpoint.empty();
        MessiTopicCheckpoint one = empty.with("0", "a");
        assertEquals(empty.shards(), Map.of());
        assertEquals(one.shards(), Map.of("0", "a"));
        assertThrows(UnsupportedOperationException.class, () -> one.shards().put("1", "b"));
        assertEquals(MessiTopicCheckpoint.parse(empty.checkpoint()), empty);
    }

    @Test
    public void thatOtherStringsAreRefused() {
        assertThrows(IllegalArgumentException.class, () -> MessiTopicCheckpoint.parse(""));
        assertThrows(IllegalArgumentException.class, () -> MessiTopicCheckpoint.parse("0=a"));
        assertThrows(IllegalArgumentException.class, () -> MessiTopicCheckpoint.parse("messi-topic-1;nothing"));
    }
}
