package no.cantara.messi.avro;

import no.cantara.messi.protos.MessiMessage;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.generic.GenericRecord;

import java.io.IOException;

/**
 * The messages of one segment, in order.
 */
final class AvroSegmentReader implements AutoCloseable {

    private final String key;
    private final DataFileReader<GenericRecord> file;
    private final AvroSegments.Summary summary;
    private long nextSequence;

    private AvroSegmentReader(String key, DataFileReader<GenericRecord> file, AvroSegments.Summary summary) {
        this.key = key;
        this.file = file;
        this.summary = summary;
        this.nextSequence = summary.previousSequence() + 1;
    }

    static AvroSegmentReader open(AvroStore store, String key) throws IOException {
        AvroStore.Blob blob = store.open(key);
        if (blob == null) {
            throw new IOException("The segment " + key + " of " + store.location() + " is gone");
        }
        try {
            DataFileReader<GenericRecord> file = new DataFileReader<>(new AvroBlobInput(blob), AvroSegments.datumReader());
            return new AvroSegmentReader(key, file, AvroSegments.summary(file));
        } catch (RuntimeException e) {
            throw new IOException("The segment " + key + " cannot be read: " + e.getMessage(), e);
        }
    }

    AvroSegments.Summary summary() {
        return summary;
    }

    /**
     * @return the sequence number of the message {@link #next()} returns
     */
    long nextSequence() {
        return nextSequence;
    }

    boolean hasNext() {
        return nextSequence <= summary.lastSequence();
    }

    MessiMessage next() throws IOException {
        try {
            if (!file.hasNext()) {
                // Avro ends a cut file without complaint; the count in the header does not
                throw new IOException("The segment " + key + " ends before its " + summary.count() + " messages");
            }
            MessiMessage message = AvroMessageSchema.toMessage(file.next());
            nextSequence++;
            return message;
        } catch (RuntimeException e) {
            throw new IOException("The segment " + key + " cannot be read: " + e.getMessage(), e);
        }
    }

    /**
     * Move to the last block of the segment.
     */
    void seekLastBlock() throws IOException {
        file.seek(summary.lastBlock());
    }

    /**
     * @return the last message of the segment
     */
    MessiMessage last() throws IOException {
        seekLastBlock();
        try {
            MessiMessage last = null;
            while (file.hasNext()) {
                last = AvroMessageSchema.toMessage(file.next());
            }
            if (last == null) {
                throw new IOException("The segment " + key + " has no last block");
            }
            return last;
        } catch (RuntimeException e) {
            throw new IOException("The segment " + key + " cannot be read: " + e.getMessage(), e);
        }
    }

    @Override
    public void close() {
        try {
            file.close();
        } catch (IOException e) {
            // reading only: nothing is lost
        }
    }
}
