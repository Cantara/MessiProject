package no.cantara.messi.avro;

import java.io.IOException;
import java.util.List;

/**
 * Where the engine keeps its files. A store maps keys such as {@code my-topic/shards/0/segments/...avro} to bytes. The
 * engine owns the keys; their parts hold only lower case letters, digits and {@code - _ . % ^ ~}, and are separated by
 * {@code /}.
 * <p>
 * A store is used by many threads. What it creates or puts must appear whole or not at all, and be durable when the
 * call returns.
 */
public interface AvroStore extends AutoCloseable {

    /**
     * @return a name of the place the store writes to, such as {@code s3://bucket/prefix}. Files left on local disk by
     * a crash are uploaded only to the location they were written for.
     */
    String location();

    boolean exists(String key) throws IOException;

    /**
     * Create an object, only if the key is free. This one property gives the gap-free numbering of segments and the
     * single-writer check, so it must hold between processes and machines.
     *
     * @return true if the object was created, or if the key already holds exactly these bytes (the answer to an
     * earlier attempt was lost); false if the key holds something else
     */
    boolean createIfAbsent(String key, byte[] content) throws IOException;

    /**
     * @return the object, for reading parts of it, or null if the key is free
     */
    Blob open(String key) throws IOException;

    /**
     * @return the object's bytes, or null if the key is free
     */
    byte[] get(String key) throws IOException;

    /**
     * Create or replace an object. Used for metadata.
     */
    void put(String key, byte[] content) throws IOException;

    /**
     * Remove an object. Removing a free key does nothing.
     */
    void delete(String key) throws IOException;

    /**
     * @param folder a key ending in {@code /}
     * @return the names of the objects directly under the folder, without the folder
     */
    List<String> list(String folder) throws IOException;

    @Override
    default void close() {
    }

    /**
     * One object, as it was when opened.
     */
    interface Blob {

        long size();

        /**
         * @return exactly {@code length} bytes from {@code offset}; the range lies within the object
         */
        byte[] read(long offset, int length) throws IOException;
    }
}
