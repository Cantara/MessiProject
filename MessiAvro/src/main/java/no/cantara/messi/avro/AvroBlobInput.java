package no.cantara.messi.avro;

import org.apache.avro.file.SeekableInput;

import java.io.IOException;

/**
 * Avro's view of a blob in a store. It reads ahead in ranges that grow while the reading is sequential, so reading a
 * header costs one small request and reading a segment few large ones.
 */
final class AvroBlobInput implements SeekableInput {

    private static final int FIRST_RANGE = 16 * 1024;
    private static final int LARGEST_RANGE = 4 * 1024 * 1024;

    private final AvroStore.Blob blob;
    private byte[] buffer = new byte[0];
    private long bufferStart;
    private long position;
    private int range = FIRST_RANGE;

    AvroBlobInput(AvroStore.Blob blob) {
        this.blob = blob;
    }

    @Override
    public void seek(long to) {
        position = to;
    }

    @Override
    public long tell() {
        return position;
    }

    @Override
    public long length() {
        return blob.size();
    }

    @Override
    public int read(byte[] into, int offset, int length) throws IOException {
        if (position >= blob.size()) {
            return -1;
        }
        if (position < bufferStart || position >= bufferStart + buffer.length) {
            boolean sequential = buffer.length > 0 && position == bufferStart + buffer.length;
            range = sequential ? Math.min(range * 2, LARGEST_RANGE) : FIRST_RANGE;
            buffer = blob.read(position, (int) Math.min(range, blob.size() - position));
            bufferStart = position;
            if (buffer.length == 0) {
                throw new IOException("The store returned no bytes at " + position + " of " + blob.size());
            }
        }
        int from = (int) (position - bufferStart);
        int count = Math.min(length, buffer.length - from);
        System.arraycopy(buffer, from, into, offset, count);
        position += count;
        return count;
    }

    @Override
    public void close() {
    }
}
