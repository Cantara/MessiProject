package no.cantara.messi.avro;

import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Predicate;

/**
 * The stored segments of one shard, for reading. Segments are numbered from 0 without gaps and never change, so the
 * end is found by asking whether numbers exist, and a header read once stays true.
 */
final class AvroShardLog {

    private static final int CACHED_SUMMARIES = 10_000;

    private final AvroStore store;
    private final String topic;
    private final String shardId;
    private volatile long known = -1;
    private final Map<Long, AvroSegments.Summary> summaries = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, AvroSegments.Summary> eldest) {
            return size() > CACHED_SUMMARIES;
        }
    };

    AvroShardLog(AvroStore store, String topic, String shardId) {
        this.store = store;
        this.topic = topic;
        this.shardId = shardId;
    }

    AvroStore store() {
        return store;
    }

    String key(long segment) {
        return AvroLayout.segmentKey(topic, shardId, segment);
    }

    boolean exists(long segment) throws IOException {
        if (segment <= known) {
            return true;
        }
        if (!store.exists(key(segment))) {
            return false;
        }
        if (segment == known + 1) {
            known = segment;
        }
        return true;
    }

    /**
     * @return the number of the last segment, -1 if there is none
     */
    long lastSegment() throws IOException {
        long low = known; // exists
        long step = 1;
        long high = low + step;
        while (store.exists(key(high))) {
            low = high;
            step *= 2;
            high = low + step;
        }
        // high does not exist, low does
        while (high - low > 1) {
            long middle = low + (high - low) / 2;
            if (store.exists(key(middle))) {
                low = middle;
            } else {
                high = middle;
            }
        }
        if (low > known) {
            known = low;
        }
        return low;
    }

    AvroSegments.Tail tail() throws IOException {
        long last = lastSegment();
        return last < 0 ? AvroSegments.Tail.EMPTY : summary(last).asTail();
    }

    AvroSegments.Summary summary(long segment) throws IOException {
        synchronized (summaries) {
            AvroSegments.Summary cached = summaries.get(segment);
            if (cached != null) {
                return cached;
            }
        }
        AvroSegments.Summary summary;
        try (AvroSegmentReader reader = open(segment)) {
            summary = reader.summary();
        }
        return summary;
    }

    AvroSegmentReader open(long segment) throws IOException {
        AvroSegmentReader reader = AvroSegmentReader.open(store, key(segment));
        if (reader.summary().segment() != segment) {
            reader.close();
            throw new IOException("The segment " + key(segment) + " says it is segment " + reader.summary().segment());
        }
        synchronized (summaries) {
            summaries.put(segment, reader.summary());
        }
        return reader;
    }

    /**
     * @return the first segment of {@code [0, last]} that matches a predicate which is false and then true along the
     * segments, or {@code last + 1} if none does
     */
    private long firstWhere(long last, Predicate<AvroSegments.Summary> predicate) throws IOException {
        long low = 0;
        long high = last + 1;
        while (low < high) {
            long middle = low + (high - low) / 2;
            if (predicate.test(summary(middle))) {
                high = middle;
            } else {
                low = middle + 1;
            }
        }
        return low;
    }

    /**
     * @return the first segment in which a message with a ULID at or after the given one can be, or {@code last + 1}
     */
    long firstSegmentReaching(ULID.Value ulid, long last) throws IOException {
        return firstWhere(last, summary -> summary.lastUlid().compareTo(ulid) >= 0);
    }

    /**
     * @return the segment that holds a sequence number, or {@code last + 1}
     */
    long segmentOfSequence(long sequence, long last) throws IOException {
        return firstWhere(last, summary -> summary.lastSequence() >= sequence);
    }

    /**
     * @return the message with the sequence number, or null if there is none yet
     */
    MessiMessage messageAt(long sequence) throws IOException {
        long last = lastSegment();
        long segment = segmentOfSequence(sequence, last);
        if (sequence < 1 || segment > last) {
            return null;
        }
        try (AvroSegmentReader reader = open(segment)) {
            while (reader.hasNext()) {
                boolean wanted = reader.nextSequence() == sequence;
                MessiMessage message = reader.next();
                if (wanted) {
                    return message;
                }
            }
        }
        return null;
    }

    /**
     * @return the sequence number of the first message with exactly this ULID, or 0 if there is none
     */
    long sequenceOf(ULID.Value ulid) throws IOException {
        long last = lastSegment();
        if (last < 0) {
            return 0;
        }
        long first = firstSegmentReaching(ulid, last);
        long lateSegments = summary(last).lateSegments();
        // in order, it is in the first segment that reaches it; stored late, in one up to the last late segment
        for (long segment = first; segment <= last && (segment == first || segment < lateSegments); segment++) {
            if (summary(segment).firstUlid().compareTo(ulid) > 0) {
                continue;
            }
            try (AvroSegmentReader reader = open(segment)) {
                while (reader.hasNext()) {
                    long sequence = reader.nextSequence();
                    if (MessiULIDUtils.toUlid(reader.next().getUlid()).equals(ulid)) {
                        return sequence;
                    }
                }
            }
        }
        return 0;
    }

    /**
     * @return the sequence number of the first message with the external id whose ULID time is in {@code [from, to]},
     * or 0 if there is none
     */
    long sequenceOfExternalId(String externalId, long from, long to) throws IOException {
        long last = lastSegment();
        if (last < 0) {
            return 0;
        }
        ULID.Value lower = MessiULIDUtils.beginningOf(Math.max(0, from));
        long lateSegments = summary(last).lateSegments();
        for (long segment = firstSegmentReaching(lower, last); segment <= last; segment++) {
            if (segment >= lateSegments && summary(segment).firstUlid().timestamp() > to) {
                return 0; // and so is everything after it
            }
            try (AvroSegmentReader reader = open(segment)) {
                while (reader.hasNext()) {
                    long sequence = reader.nextSequence();
                    MessiMessage message = reader.next();
                    long timestamp = MessiULIDUtils.toUlid(message.getUlid()).timestamp();
                    if (timestamp >= from && timestamp <= to && externalId.equals(message.getExternalId())) {
                        return sequence;
                    }
                }
            }
        }
        return 0;
    }

    MessiMessage lastMessage() throws IOException {
        long last = lastSegment();
        if (last < 0) {
            return null;
        }
        try (AvroSegmentReader reader = open(last)) {
            return reader.last();
        }
    }
}
