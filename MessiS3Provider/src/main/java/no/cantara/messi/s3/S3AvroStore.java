package no.cantara.messi.s3;

import no.cantara.messi.avro.AvroStore;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.exception.AbortedException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.zip.CRC32C;

/**
 * Keys as objects in a bucket, under an optional prefix. A segment is created with {@code If-None-Match: *}, which S3
 * refuses when the key is taken: the single-writer check across machines. Reads of a segment are pinned to the object
 * that was opened with {@code If-Match}.
 * <p>
 * The credentials need {@code s3:ListBucket} on the bucket (without it S3 answers 403 instead of 404 for a free key)
 * and get, put and delete on the objects.
 */
public class S3AvroStore implements AvroStore {

    private static final String CONTENT_TYPE = "application/avro";

    private final S3Client s3;
    private final String bucket;
    private final String prefix;

    /**
     * @param s3 closed together with the store
     */
    public S3AvroStore(S3Client s3, String bucket, String keyPrefix) {
        this.s3 = Objects.requireNonNull(s3);
        this.bucket = Objects.requireNonNull(bucket);
        this.prefix = normalize(keyPrefix);
    }

    private static String normalize(String keyPrefix) {
        if (keyPrefix == null) {
            return "";
        }
        String prefix = keyPrefix.replaceAll("^/+|/+$", "");
        return prefix.isEmpty() ? "" : prefix + "/";
    }

    /**
     * Fail at start when the bucket is missing or may not be listed, not at the first upload.
     */
    void verifyAccess() throws IOException {
        call(() -> s3.listObjectsV2(request -> request.bucket(bucket).prefix(prefix).maxKeys(1)));
    }

    @Override
    public String location() {
        return "s3://" + bucket + "/" + prefix;
    }

    @Override
    public boolean exists(String key) throws IOException {
        return head(key) != null;
    }

    private HeadObjectResponse head(String key) throws IOException {
        try {
            return call(() -> s3.headObject(request -> request.bucket(bucket).key(prefix + key)));
        } catch (IOException e) {
            if (isNotFound(e.getCause())) {
                return null;
            }
            throw e;
        }
    }

    private static boolean isNotFound(Throwable t) {
        return t instanceof NoSuchKeyException || (t instanceof S3Exception && ((S3Exception) t).statusCode() == 404);
    }

    @Override
    public boolean createIfAbsent(String key, byte[] content) throws IOException {
        try {
            call(() -> s3.putObject(request -> request.bucket(bucket).key(prefix + key)
                            .ifNoneMatch("*")
                            .contentType(CONTENT_TYPE)
                            .checksumCRC32C(crc32c(content)), // S3 refuses bytes that were changed on the way
                    RequestBody.fromBytes(content)));
            return true;
        } catch (IOException e) {
            if (e.getCause() instanceof S3Exception && ((S3Exception) e.getCause()).statusCode() == 412) {
                // taken: by an earlier attempt of ours whose answer was lost, or by another writer
                return Arrays.equals(content, get(key));
            }
            throw e; // also 409, a concurrent upload to the key: the engine tries again
        }
    }

    private static String crc32c(byte[] content) {
        CRC32C crc = new CRC32C();
        crc.update(content);
        return Base64.getEncoder().encodeToString(ByteBuffer.allocate(4).putInt((int) crc.getValue()).array());
    }

    @Override
    public Blob open(String key) throws IOException {
        HeadObjectResponse head = head(key);
        if (head == null) {
            return null;
        }
        long size = head.contentLength();
        String etag = head.eTag();
        return new Blob() {
            @Override
            public long size() {
                return size;
            }

            @Override
            public byte[] read(long offset, int length) throws IOException {
                ResponseBytes<GetObjectResponse> bytes = call(() -> s3.getObjectAsBytes(request -> request
                        .bucket(bucket).key(prefix + key)
                        .ifMatch(etag)
                        .range("bytes=" + offset + "-" + (offset + length - 1))));
                byte[] read = bytes.asByteArrayUnsafe();
                if (read.length != length) {
                    throw new IOException("Asked for " + length + " bytes of " + key + ", got " + read.length);
                }
                return read;
            }
        };
    }

    @Override
    public byte[] get(String key) throws IOException {
        try {
            return call(() -> s3.getObjectAsBytes(request -> request.bucket(bucket).key(prefix + key))).asByteArrayUnsafe();
        } catch (IOException e) {
            if (isNotFound(e.getCause())) {
                return null;
            }
            throw e;
        }
    }

    @Override
    public void put(String key, byte[] content) throws IOException {
        call(() -> s3.putObject(request -> request.bucket(bucket).key(prefix + key), RequestBody.fromBytes(content)));
    }

    @Override
    public void delete(String key) throws IOException {
        call(() -> s3.deleteObject(request -> request.bucket(bucket).key(prefix + key)));
    }

    @Override
    public List<String> list(String folder) throws IOException {
        String listed = prefix + folder;
        return call(() -> {
            List<String> names = new ArrayList<>();
            for (S3Object object : s3.listObjectsV2Paginator(request -> request.bucket(bucket).prefix(listed).delimiter("/"))
                    .contents()) {
                names.add(object.key().substring(listed.length()));
            }
            return names;
        });
    }

    private <T> T call(Supplier<T> request) throws IOException {
        try {
            return request.get();
        } catch (AbortedException e) {
            Thread.currentThread().interrupt(); // the SDK gave up because of an interrupt
            InterruptedIOException interrupted = new InterruptedIOException("Interrupted while calling " + location());
            interrupted.initCause(e);
            throw interrupted;
        } catch (SdkException e) {
            throw new IOException("S3 request to " + location() + " failed: " + e.getMessage(), e);
        }
    }

    @Override
    public void close() {
        s3.close();
    }

    @Override
    public String toString() {
        return "S3AvroStore{" + location() + '}';
    }
}
