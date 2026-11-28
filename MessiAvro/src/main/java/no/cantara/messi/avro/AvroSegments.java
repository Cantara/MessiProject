package no.cantara.messi.avro;

import java.io.FilterInputStream;
import java.io.EOFException;
import java.io.BufferedInputStream;
import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The format of a segment: an Avro object container file whose header says where it belongs and what it holds.
 * <p>
 * The part of the header that is only known when the segment is complete is written as placeholders of a fixed width
 * and filled in when the window is sealed.
 */
final class AvroSegments {

    private static final String SEGMENT = "messi.segment";
    private static final String STORE = "messi.store";
    private static final String PREVIOUS_ULID = "messi.previous-ulid";
    private static final String PREVIOUS_SEQUENCE = "messi.previous-sequence";
    private static final String PREVIOUS_LATE = "messi.previous-late-segments";
    private static final String FIRST_ULID = "messi.first-ulid";
    private static final String LAST_ULID = "messi.last-ulid";
    private static final String COUNT = "messi.count";
    private static final String LAST_BLOCK = "messi.last-block";
    private static final String LATE = "messi.late-segments";

    private static final String NO_ULID = "00000000000000000000000000";
    private static final String NO_NUMBER = number(0);
    private static final int MAX_HEADER_BYTES = 64 * 1024;
    /**
     * Avro never ends a block by itself: the writer ends blocks between publish calls.
     */
    private static final int NO_AUTOMATIC_BLOCKS = 1 << 30;

    private AvroSegments() {
    }

    /**
     * The end of a shard: what the next segment follows.
     *
     * @param segment      the number of the last segment, -1 if there is none
     * @param lastUlid     the greatest ULID stored in the shard
     * @param lastSequence the sequence number of the last message, 0 if there is none
     * @param lateSegments one more than the number of the last segment that holds a ULID lower than one stored before
     *                     it, 0 if there is none: only segments below this need to be searched for a ULID that is not
     *                     where the order would put it
     */
    record Tail(long segment, ULID.Value lastUlid, long lastSequence, long lateSegments) {
        static final Tail EMPTY = new Tail(-1, MessiULIDUtils.beginningOfTime(), 0, 0);
    }

    /**
     * What the header of a complete segment says.
     *
     * @param firstUlid the lowest ULID in the segment
     * @param lastUlid  the greatest ULID in the shard up to and with this segment, so it never decreases
     * @param lastBlock the offset of the last block
     */
    record Summary(long segment, ULID.Value previousUlid, long previousSequence, ULID.Value firstUlid,
                   ULID.Value lastUlid, long count, long lastBlock, long lateSegments) {

        long lastSequence() {
            return previousSequence + count;
        }

        Tail asTail() {
            return new Tail(segment, lastUlid, lastSequence(), lateSegments);
        }
    }

    /**
     * Collects the summary of a segment while its messages are written.
     */
    static final class Collector {
        private final long segment;
        private final Tail previous;
        private ULID.Value firstUlid;
        private ULID.Value lastUlid;
        private long count;
        private long lateSegments;

        Collector(long segment, Tail previous) {
            this.segment = segment;
            this.previous = previous;
            this.lastUlid = previous.lastUlid();
            this.lateSegments = previous.lateSegments();
        }

        void add(MessiMessage message) {
            ULID.Value ulid = MessiULIDUtils.toUlid(message.getUlid());
            if (ulid.compareTo(lastUlid) < 0) {
                lateSegments = segment + 1;
            } else {
                lastUlid = ulid;
            }
            if (firstUlid == null || ulid.compareTo(firstUlid) < 0) {
                firstUlid = ulid;
            }
            count++;
        }

        long count() {
            return count;
        }

        long nextSequence() {
            return previous.lastSequence() + count + 1;
        }

        Tail previous() {
            return previous;
        }

        long segment() {
            return segment;
        }

        Summary summary(long lastBlock) {
            return new Summary(segment, previous.lastUlid(), previous.lastSequence(), firstUlid, lastUlid, count,
                    lastBlock, lateSegments);
        }
    }

    /**
     * A writer with the header set, the summary as placeholders.
     */
    static DataFileWriter<GenericRecord> writer(String store, long segment, Tail previous, String codec) {
        DataFileWriter<GenericRecord> writer = new DataFileWriter<>(new GenericDatumWriter<>(AvroMessageSchema.SCHEMA));
        writer.setCodec(CodecFactory.fromString(codec));
        writer.setMeta(SEGMENT, Long.toString(segment));
        writer.setMeta(STORE, store);
        writer.setMeta(PREVIOUS_ULID, previous.lastUlid().toString());
        writer.setMeta(PREVIOUS_SEQUENCE, Long.toString(previous.lastSequence()));
        writer.setMeta(PREVIOUS_LATE, Long.toString(previous.lateSegments()));
        writer.setMeta(FIRST_ULID, NO_ULID);
        writer.setMeta(LAST_ULID, NO_ULID);
        writer.setMeta(COUNT, NO_NUMBER);
        writer.setMeta(LAST_BLOCK, NO_NUMBER);
        writer.setMeta(LATE, NO_NUMBER);
        return writer;
    }

    /**
     * Create the file with blocks that only the caller ends. Avro sizes its block buffer from the sync interval when
     * the file is created, so it is created with the expected size and the interval raised afterwards.
     */
    static void create(DataFileWriter<GenericRecord> writer, OutputStream out, int blockBytes) throws IOException {
        writer.setFlushOnEveryBlock(true);
        writer.setSyncInterval(Math.max(32, Math.min(blockBytes, NO_AUTOMATIC_BLOCKS)));
        writer.create(AvroMessageSchema.SCHEMA, out);
        writer.setSyncInterval(NO_AUTOMATIC_BLOCKS);
    }

    /**
     * A complete segment in memory, in blocks of about {@code blockBytes}.
     */
    static byte[] encode(String store, long segment, Tail previous, List<MessiMessage> messages, int blockBytes,
                         String codec) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        Collector collector = new Collector(segment, previous);
        long headerEnd;
        long lastBlock;
        try (DataFileWriter<GenericRecord> writer = writer(store, segment, previous, codec)) {
            create(writer, out, blockBytes);
            headerEnd = writer.sync();
            lastBlock = headerEnd;
            long bytes = 0;
            for (MessiMessage message : messages) {
                if (bytes >= blockBytes) {
                    lastBlock = writer.sync();
                    bytes = 0;
                }
                writer.append(AvroMessageSchema.toRecord(message));
                bytes += message.getSerializedSize();
                collector.add(message);
            }
        }
        byte[] file = out.toByteArray();
        if (collector.count() > 0) {
            byte[] header = Arrays.copyOf(file, (int) headerEnd);
            summaryValues(header, collector.summary(lastBlock))
                    .forEach((offset, value) -> System.arraycopy(value, 0, file, offset, value.length));
        }
        return file;
    }

    /**
     * Fill in the summary of a closed window file and force it to disk. A {@link RandomAccessFile}, not a channel: an
     * interrupted caller must not close the file.
     */
    static void fillSummary(Path file, Summary summary, long headerBytes) throws IOException {
        if (headerBytes > MAX_HEADER_BYTES) {
            throw new IOException("The header of " + file + " is unreasonably large: " + headerBytes);
        }
        try (RandomAccessFile out = new RandomAccessFile(file.toFile(), "rw")) {
            byte[] header = new byte[(int) headerBytes];
            out.readFully(header);
            for (Map.Entry<Integer, byte[]> value : summaryValues(header, summary).entrySet()) {
                out.seek(value.getKey());
                out.write(value.getValue());
            }
            out.getFD().sync();
        }
    }

    private static Map<Integer, byte[]> summaryValues(byte[] header, Summary summary) {
        Map<Integer, byte[]> values = new LinkedHashMap<>();
        values.put(valueOffset(header, FIRST_ULID, NO_ULID), ascii(summary.firstUlid().toString()));
        values.put(valueOffset(header, LAST_ULID, NO_ULID), ascii(summary.lastUlid().toString()));
        values.put(valueOffset(header, COUNT, NO_NUMBER), ascii(number(summary.count())));
        values.put(valueOffset(header, LAST_BLOCK, NO_NUMBER), ascii(number(summary.lastBlock())));
        values.put(valueOffset(header, LATE, NO_NUMBER), ascii(number(summary.lateSegments())));
        return values;
    }

    /**
     * Find a value in the header by the key before it, as Avro writes them: the key's length (zig-zag, one byte), its
     * bytes, the value's length (one byte) and the value.
     */
    private static int valueOffset(byte[] header, String key, String placeholder) {
        byte[] name = ascii(key);
        byte[] pattern = new byte[name.length + 2];
        pattern[0] = (byte) (name.length << 1);
        System.arraycopy(name, 0, pattern, 1, name.length);
        pattern[pattern.length - 1] = (byte) (placeholder.length() << 1);
        for (int i = 0; i + pattern.length + placeholder.length() <= header.length; i++) {
            if (Arrays.equals(header, i, i + pattern.length, pattern, 0, pattern.length)) {
                return i + pattern.length;
            }
        }
        throw new IllegalStateException("The header has no " + key + " to fill in");
    }

    /**
     * @throws IOException if the header has no summary: the file is not a complete segment of this format
     */
    static Summary summary(DataFileStream<GenericRecord> file) throws IOException {
        long count = Long.parseLong(meta(file, COUNT));
        if (count < 1) {
            throw new IOException("The segment's header has no summary: it is an open window, not a segment");
        }
        return new Summary(Long.parseLong(meta(file, SEGMENT)),
                ULID.parseULID(meta(file, PREVIOUS_ULID)),
                Long.parseLong(meta(file, PREVIOUS_SEQUENCE)),
                ULID.parseULID(meta(file, FIRST_ULID)),
                ULID.parseULID(meta(file, LAST_ULID)),
                count,
                Long.parseLong(meta(file, LAST_BLOCK)),
                Long.parseLong(meta(file, LATE)));
    }

    private static String meta(DataFileStream<GenericRecord> file, String key) throws IOException {
        byte[] value = file.getMeta(key);
        if (value == null) {
            throw new IOException("Not a Messi segment, the header has no " + key);
        }
        return new String(value, StandardCharsets.UTF_8);
    }

    static GenericDatumReader<GenericRecord> datumReader() {
        return new GenericDatumReader<>(null, AvroMessageSchema.SCHEMA);
    }

    /**
     * What a window file left on disk holds.
     *
     * @param previous what it was written after
     * @param messages the messages of its complete blocks
     * @param sealed   the number of messages its header claims, 0 if it was never sealed
     */
    record Leftover(String store, long segment, Tail previous, List<MessiMessage> messages, long sealed) {
    }

    /**
     * Read a window file left on disk, keeping every complete block. Avro reads a block whole and checks the marker
     * after it before it returns the block's records, so a block cut short by a crash is left out.
     *
     * @return the leftover, or null if not even its header was written, so nothing was appended
     * @throws IOException if the file could not be read, or its header is whole but cannot be understood, as with a
     *                     codec whose library is missing: the file may hold messages and is to be kept
     */
    static Leftover readLeftover(Path path) throws IOException {
        try (FailureNoting in = new FailureNoting(Files.newInputStream(path))) {
            DataFileStream<GenericRecord> file;
            try {
                file = new DataFileStream<>(in, datumReader());
            } catch (IOException | RuntimeException e) {
                in.rethrow();
                if (isCutShort(e) || isBlank(path)) {
                    return null;
                }
                throw new IOException("The window " + path + " cannot be read and is kept: " + e.getMessage(), e);
            }
            try (file) {
                if (file.getMeta(SEGMENT) == null || file.getMeta(PREVIOUS_ULID) == null) {
                    throw new IOException("Not a window of this format, kept: " + path);
                }
                List<MessiMessage> messages = new ArrayList<>();
                try {
                    while (file.hasNext()) {
                        messages.add(AvroMessageSchema.toMessage(file.next()));
                    }
                } catch (RuntimeException e) {
                    // A torn or damaged block ends what can be kept. Not only AvroRuntimeException: a file cut between
                    // a block's record count and its size makes hasNext() true and next() throw anything.
                }
                in.rethrow(); // a failing disk is not a torn block
                Tail previous = new Tail(Long.parseLong(meta(file, SEGMENT)) - 1,
                        ULID.parseULID(meta(file, PREVIOUS_ULID)),
                        Long.parseLong(meta(file, PREVIOUS_SEQUENCE)),
                        Long.parseLong(meta(file, PREVIOUS_LATE)));
                return new Leftover(meta(file, STORE), Long.parseLong(meta(file, SEGMENT)), previous, messages,
                        Long.parseLong(meta(file, COUNT)));
            }
        }
    }

    private static boolean isCutShort(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof EOFException) {
                return true;
            }
        }
        return false;
    }

    /**
     * Empty, or only zeros, as a machine crash can leave a file whose content never reached the disk.
     */
    private static boolean isBlank(Path path) throws IOException {
        try (InputStream in = new BufferedInputStream(Files.newInputStream(path))) {
            for (int b = in.read(); b >= 0; b = in.read()) {
                if (b != 0) {
                    return false;
                }
            }
            return true;
        }
    }

    /**
     * Remembers a failure to read, which Avro would otherwise not tell apart from content it cannot parse.
     */
    private static final class FailureNoting extends FilterInputStream {
        private IOException failure;

        private FailureNoting(InputStream in) {
            super(in);
        }

        @Override
        public int read() throws IOException {
            try {
                return super.read();
            } catch (IOException e) {
                failure = e;
                throw e;
            }
        }

        @Override
        public int read(byte[] bytes, int offset, int length) throws IOException {
            try {
                return super.read(bytes, offset, length);
            } catch (IOException e) {
                failure = e;
                throw e;
            }
        }

        void rethrow() throws IOException {
            if (failure != null) {
                throw failure;
            }
        }
    }

    private static String number(long value) {
        return String.format("%019d", value);
    }

    private static byte[] ascii(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }
}
