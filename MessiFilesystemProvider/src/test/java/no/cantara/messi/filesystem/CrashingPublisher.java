package no.cantara.messi.filesystem;

import com.google.protobuf.ByteString;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.avro.AvroMessiClient;
import no.cantara.messi.avro.AvroSettings;
import no.cantara.messi.avro.AvroStore;
import no.cantara.messi.protos.MessiMessage;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Publishes calls of three messages until it is killed, printing {@code ACK <call>} after each call that returned.
 */
public class CrashingPublisher {

    static final String TOPIC = "crash";
    static final int PER_CALL = 3;

    public static void main(String[] args) {
        Path root = Paths.get(args[0]);
        String round = args[1];
        try (AvroMessiClient client = client(root);
             MessiProducer producer = client.topicOf(TOPIC).producer()) {
            System.out.println("READY");
            for (int call = 0; ; call++) {
                MessiMessage[] messages = new MessiMessage[PER_CALL];
                for (int i = 0; i < PER_CALL; i++) {
                    messages[i] = MessiMessage.newBuilder()
                            .setExternalId(round + "-" + call + "-" + i)
                            .putData("d", ByteString.copyFrom(new byte[ThreadLocalRandom.current().nextInt(1, 200)]))
                            .build();
                }
                producer.publish(messages);
                System.out.println("ACK " + call);
            }
        }
    }

    /**
     * Small windows and a store that dawdles, so that a kill lands during publishing, sealing and uploading alike.
     */
    static AvroMessiClient client(Path root) {
        AvroSettings settings = new AvroSettings(root.resolve("tmp"), 3600, 3_000, 1_000, 3, 30, 20, 30_000, 3, null, 1);
        return new AvroMessiClient(new SlowStore(new FilesystemAvroStore(root.resolve("store"))), settings, "filesystem");
    }

    private record SlowStore(AvroStore store) implements AvroStore {

        private static void dawdle() {
            try {
                Thread.sleep(ThreadLocalRandom.current().nextInt(0, 15));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public boolean createIfAbsent(String key, byte[] content) throws IOException {
            dawdle();
            boolean created = store.createIfAbsent(key, content);
            dawdle(); // the segment is stored, the window not yet removed
            return created;
        }

        @Override
        public String location() {
            return store.location();
        }

        @Override
        public boolean exists(String key) throws IOException {
            return store.exists(key);
        }

        @Override
        public Blob open(String key) throws IOException {
            return store.open(key);
        }

        @Override
        public byte[] get(String key) throws IOException {
            return store.get(key);
        }

        @Override
        public void put(String key, byte[] content) throws IOException {
            store.put(key, content);
        }

        @Override
        public void delete(String key) throws IOException {
            store.delete(key);
        }

        @Override
        public List<String> list(String folder) throws IOException {
            return store.list(folder);
        }
    }
}
