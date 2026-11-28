package no.cantara.messi.cloudstorage;

import com.google.cloud.ReadChannel;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobListOption;
import com.google.cloud.storage.Storage.BlobTargetOption;
import com.google.cloud.storage.StorageException;
import no.cantara.messi.avro.AvroStore;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Keys as objects in a bucket, under an optional prefix. A segment is created with {@code ifGenerationMatch=0}, which
 * Cloud Storage refuses when the object exists: the single-writer check across machines. Reads of a segment are pinned
 * to the generation that was opened.
 */
public class GCSAvroStore implements AvroStore {

    private static final String CONTENT_TYPE = "application/avro";

    private final Storage storage;
    private final String bucket;
    private final String prefix;

    /**
     * @param storage closed together with the store
     */
    public GCSAvroStore(Storage storage, String bucket, String keyPrefix) {
        this.storage = Objects.requireNonNull(storage);
        this.bucket = Objects.requireNonNull(bucket);
        String trimmed = keyPrefix == null ? "" : keyPrefix.replaceAll("^/+|/+$", "");
        this.prefix = trimmed.isEmpty() ? "" : trimmed + "/";
    }

    /**
     * Fail at start when the bucket is missing or may not be listed, not at the first upload.
     */
    void verifyAccess() throws IOException {
        call(() -> storage.list(bucket, BlobListOption.prefix(prefix), BlobListOption.pageSize(1)));
    }

    @Override
    public String location() {
        return "gs://" + bucket + "/" + prefix;
    }

    private BlobId id(String key) {
        return BlobId.of(bucket, prefix + key);
    }

    @Override
    public boolean exists(String key) throws IOException {
        return call(() -> storage.get(id(key))) != null;
    }

    @Override
    public boolean createIfAbsent(String key, byte[] content) throws IOException {
        // the client computes the CRC32C and MD5 of the bytes, and the server checks them
        BlobInfo blob = BlobInfo.newBuilder(id(key)).setContentType(CONTENT_TYPE).build();
        try {
            call(() -> storage.create(blob, content, BlobTargetOption.doesNotExist()));
            return true;
        } catch (IOException e) {
            if (e.getCause() instanceof StorageException && ((StorageException) e.getCause()).getCode() == 412) {
                // taken: by an earlier attempt of ours whose answer was lost, or by another writer
                return Arrays.equals(content, get(key));
            }
            throw e;
        }
    }

    @Override
    public Blob open(String key) throws IOException {
        com.google.cloud.storage.Blob found = call(() -> storage.get(id(key)));
        if (found == null) {
            return null;
        }
        long size = found.getSize();
        BlobId pinned = BlobId.of(bucket, prefix + key, found.getGeneration());
        return new Blob() {
            @Override
            public long size() {
                return size;
            }

            @Override
            public byte[] read(long offset, int length) throws IOException {
                ByteBuffer bytes = ByteBuffer.allocate(length);
                try (ReadChannel channel = storage.reader(pinned)) {
                    channel.setChunkSize(0); // the range below is the request
                    channel.seek(offset);
                    channel.limit(offset + length);
                    while (bytes.hasRemaining()) {
                        if (channel.read(bytes) < 0) {
                            throw new IOException("The object " + key + " ends before " + (offset + length));
                        }
                    }
                } catch (StorageException e) {
                    throw new IOException("Reading " + key + " of " + location() + " failed: " + e.getMessage(), e);
                }
                return bytes.array();
            }
        };
    }

    @Override
    public byte[] get(String key) throws IOException {
        try {
            return call(() -> storage.readAllBytes(id(key)));
        } catch (IOException e) {
            if (e.getCause() instanceof StorageException && ((StorageException) e.getCause()).getCode() == 404) {
                return null;
            }
            throw e;
        }
    }

    @Override
    public void put(String key, byte[] content) throws IOException {
        call(() -> storage.create(BlobInfo.newBuilder(id(key)).build(), content));
    }

    @Override
    public void delete(String key) throws IOException {
        call(() -> storage.delete(id(key)));
    }

    @Override
    public List<String> list(String folder) throws IOException {
        String listed = prefix + folder;
        return call(() -> {
            List<String> names = new ArrayList<>();
            for (com.google.cloud.storage.Blob blob : storage.list(bucket, BlobListOption.prefix(listed),
                    BlobListOption.currentDirectory()).iterateAll()) {
                if (!blob.isDirectory()) {
                    names.add(blob.getName().substring(listed.length()));
                }
            }
            return names;
        });
    }

    private <T> T call(Supplier<T> request) throws IOException {
        try {
            return request.get();
        } catch (StorageException e) {
            throw new IOException("Cloud Storage request to " + location() + " failed: " + e.getMessage(), e);
        }
    }

    @Override
    public void close() {
        try {
            storage.close();
        } catch (Exception e) {
            throw new IllegalStateException("Closing the Cloud Storage client failed", e);
        }
    }

    @Override
    public String toString() {
        return "GCSAvroStore{" + location() + '}';
    }
}
