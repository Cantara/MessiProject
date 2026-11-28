package no.cantara.messi.cloudstorage;

import com.google.protobuf.ByteString;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiShard;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.api.MessiWriterConflictException;
import no.cantara.messi.avro.AvroStore;
import no.cantara.messi.protos.MessiMessage;
import org.testng.annotations.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

/**
 * What the engine relies on in the store, against the emulator.
 */
public class GCSStoreTest {

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static MessiMessage message(String externalId) {
        return MessiMessage.newBuilder().setExternalId(externalId).putData("d", ByteString.copyFromUtf8(externalId)).build();
    }

    @Test
    public void thatAKeyIsCreatedOnce() throws IOException {
        String prefix = "store-" + UUID.randomUUID();
        try (AvroStore store = GCSUnderTest.store(prefix)) {
            assertFalse(store.exists("t/segments/0.avro"));
            assertNull(store.open("t/segments/0.avro"));
            assertNull(store.get("t/segments/0.avro"));
            assertTrue(store.createIfAbsent("t/segments/0.avro", bytes("first")));
            assertTrue(store.createIfAbsent("t/segments/0.avro", bytes("first")), "the same bytes again");
            assertFalse(store.createIfAbsent("t/segments/0.avro", bytes("second")), "the key is taken");
            assertTrue(store.exists("t/segments/0.avro"));
            assertEquals(store.get("t/segments/0.avro"), bytes("first"));
            AvroStore.Blob blob = store.open("t/segments/0.avro");
            assertEquals(blob.size(), 5);
            assertEquals(blob.read(1, 3), bytes("irs"));
            assertEquals(blob.read(0, 5), bytes("first"));

            store.put("t/metadata/k1", bytes("one"));
            store.put("t/metadata/k1", bytes("two"));
            store.put("t/metadata/k2", bytes("other"));
            assertEquals(store.get("t/metadata/k1"), bytes("two"));
            assertEquals(store.list("t/metadata/"), List.of("k1", "k2"));
            assertEquals(store.list("t/"), List.of(), "only what is directly in the folder");
            store.delete("t/metadata/k1");
            store.delete("t/metadata/k1");
            assertEquals(store.list("t/metadata/"), List.of("k2"));
        }
    }

    @Test
    public void thatManyMetadataKeysAreAllListed() throws IOException {
        try (AvroStore store = GCSUnderTest.store("many-" + UUID.randomUUID())) {
            for (int i = 0; i < 1_005; i++) { // more than one page of a listing
                store.put(String.format("m/%04d", i), bytes("x"));
            }
            assertEquals(store.list("m/").size(), 1_005);
        }
    }

    @Test
    public void thatTheSecondWriterOfATopicLoses() throws Exception {
        String topic = "conflict-" + UUID.randomUUID();
        try (MessiClient first = GCSUnderTest.create();
             MessiClient second = GCSUnderTest.create()) {
            MessiProducer one = first.topicOf(topic).producer();
            MessiProducer two = second.topicOf(topic).producer();
            one.publish(message("one"));
            two.publish(message("two"));
            one.close();
            assertThrows(MessiWriterConflictException.class, two::close);
            MessiShard shard = second.topicOf(topic).shardOf("0");
            List<String> stored = new ArrayList<>();
            try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
                MessiMessage message;
                while ((message = consumer.receive(0, TimeUnit.SECONDS)) != null) {
                    stored.add(message.getExternalId());
                }
            }
            assertEquals(stored, List.of("one"));
        }
    }

    @Test
    public void thatAMissingBucketFailsAtStart() {
        assertThrows(MessiException.class, () -> GCSUnderTest.create("no-such-bucket-" + UUID.randomUUID()));
    }
}
