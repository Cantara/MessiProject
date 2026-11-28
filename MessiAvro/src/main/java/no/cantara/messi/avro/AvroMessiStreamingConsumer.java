package no.cantara.messi.avro;

import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiNoSuchExternalIdException;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiSerialExecutor;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Reads a shard of the Avro engine segment by segment. Its position is the sequence number of the next message.
 */
public class AvroMessiStreamingConsumer implements MessiStreamingConsumer {

    /**
     * The position as a cursor would describe it.
     */
    private record Position(ULID.Value ulid, Long sequence, boolean inclusive) {
        static Position after(MessiMessage message, long sequence) {
            return new Position(MessiULIDUtils.toUlid(message.getUlid()), sequence, false);
        }
    }

    private final AvroMessiShard shard;
    private final AvroShardLog log;
    private final AvroMessiClient client;
    private final MessiSerialExecutor async;
    private final ReentrantLock lock = new ReentrantLock();
    private volatile boolean closed;

    // guarded by lock
    private long nextSequence;
    private ULID.Value from; // while set, messages before it are skipped
    private boolean fromInclusive;
    private long segment = -1; // the segment that holds nextSequence, -1 if it has to be searched for
    private AvroSegmentReader reader;
    private Position position;
    private Position previous;
    private MessiMessage unread; // received for a future that was cancelled meanwhile
    private Position unreadPosition;

    AvroMessiStreamingConsumer(AvroMessiShard shard, AvroShardLog log, AvroMessiCursor cursor) {
        this.shard = shard;
        this.log = log;
        this.client = shard.topic().client();
        this.async = new MessiSerialExecutor("messi-avro-consumer-" + shard.topic().name());
        try {
            resolve(cursor);
        } catch (IOException e) {
            throw new MessiException("Cannot find the cursor's position in topic " + shard.topic().name(), e);
        }
    }

    private void resolve(AvroMessiCursor cursor) throws IOException {
        switch (cursor.type) {
            case OLDEST_RETAINED -> at(1, new Position(null, 1L, true));
            case NOW -> {
                AvroSegments.Tail tail = log.tail();
                at(tail.lastSequence() + 1, new Position(null, tail.lastSequence() + 1, true));
                segment = tail.segment() + 1;
            }
            case AT_PROVIDER_SEQUENCE -> {
                long sequence = sequenceOf(cursor.sequenceNumber);
                at(Math.max(1, cursor.inclusive ? sequence : sequence + 1), new Position(null, sequence, cursor.inclusive));
            }
            case AT_ULID -> atUlid(cursor);
            case AT_PROVIDER_TIME -> fromUlid(MessiULIDUtils.beginningOf(
                    Math.max(0, cursor.timestamp.toEpochMilli() + (cursor.inclusive ? 0 : 1))), true);
            case AT_EXTERNAL_ID -> {
                long approximately = cursor.externalIdTimestamp.toEpochMilli();
                long tolerance = cursor.externalIdTimestampTolerance.toMillis();
                long sequence = log.sequenceOfExternalId(cursor.externalId, approximately - tolerance, approximately + tolerance);
                if (sequence == 0) {
                    throw new MessiNoSuchExternalIdException("externalId not found: " + cursor.externalId);
                }
                at(cursor.inclusive ? sequence : sequence + 1, new Position(null, sequence, cursor.inclusive));
            }
        }
    }

    private static long sequenceOf(String sequenceNumber) {
        try {
            return Long.parseLong(sequenceNumber);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Not a sequence number of the Avro engine: " + sequenceNumber, e);
        }
    }

    private void atUlid(AvroMessiCursor cursor) throws IOException {
        long sequence = 0;
        if (cursor.sequenceNumber != null) {
            long hint = sequenceOf(cursor.sequenceNumber);
            MessiMessage message = log.messageAt(hint);
            if (message != null && MessiULIDUtils.toUlid(message.getUlid()).equals(cursor.ulid)) {
                sequence = hint;
            }
        }
        if (sequence == 0) {
            sequence = log.sequenceOf(cursor.ulid);
        }
        if (sequence == 0) {
            fromUlid(cursor.ulid, cursor.inclusive);
        } else {
            at(cursor.inclusive ? sequence : sequence + 1, new Position(cursor.ulid, sequence, cursor.inclusive));
        }
    }

    private void at(long sequence, Position at) {
        nextSequence = sequence;
        from = null;
        segment = -1;
        position = at;
    }

    private void fromUlid(ULID.Value ulid, boolean inclusive) throws IOException {
        long last = log.lastSegment();
        long first = last < 0 ? 0 : log.firstSegmentReaching(ulid, last);
        if (first > last) {
            nextSequence = last < 0 ? 1 : log.summary(last).lastSequence() + 1;
        } else {
            nextSequence = log.summary(first).previousSequence() + 1;
        }
        segment = first > last ? last + 1 : first;
        from = ulid;
        fromInclusive = inclusive;
        position = new Position(ulid, null, inclusive);
    }

    @Override
    public String topic() {
        return shard.topic().name();
    }

    @Override
    public MessiMessage receive(int timeout, TimeUnit unit) throws InterruptedException, MessiClosedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        async.settle();
        while (true) {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            long seen = client.generation();
            lock.lockInterruptibly();
            try {
                requireOpen();
                MessiMessage message = poll();
                if (message != null) {
                    return message;
                }
            } catch (MessiException e) {
                if (Thread.interrupted()) {
                    throw new InterruptedException(); // the store gave up its request because of the interrupt
                }
                throw e;
            } finally {
                lock.unlock();
            }
            long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remaining <= 0) {
                return null;
            }
            client.awaitUpload(seen, Math.min(remaining, client.settings().pollIntervalMillis()));
        }
    }

    /**
     * @return the next message that is stored, or null
     */
    private MessiMessage poll() {
        if (unread != null) {
            MessiMessage message = unread;
            unread = null;
            previous = position;
            position = unreadPosition;
            return message;
        }
        try {
            while (!closed) {
                if (reader == null) {
                    if (segment < 0) {
                        long last = log.lastSegment();
                        segment = last < 0 ? 0 : log.segmentOfSequence(nextSequence, last);
                    }
                    if (!log.exists(segment)) {
                        return null;
                    }
                    reader = log.open(segment);
                }
                while (reader.hasNext()) {
                    long sequence = reader.nextSequence();
                    MessiMessage message = reader.next();
                    if (sequence < nextSequence) {
                        continue;
                    }
                    nextSequence = sequence + 1;
                    if (from != null) {
                        int comparison = MessiULIDUtils.toUlid(message.getUlid()).compareTo(from);
                        if (comparison < 0 || (comparison == 0 && !fromInclusive)) {
                            continue;
                        }
                        from = null;
                    }
                    previous = position;
                    position = Position.after(message, sequence);
                    return message;
                }
                closeReader();
                segment++;
            }
            return null;
        } catch (IOException e) {
            closeReader();
            segment = -1; // search again: the position is the sequence number
            throw new MessiException("Reading topic " + topic() + " failed", e);
        }
    }

    @Override
    public CompletableFuture<MessiMessage> receiveAsync() {
        return async.submit(stop -> {
            while (!stop.getAsBoolean()) {
                MessiMessage message = receive(100, TimeUnit.MILLISECONDS);
                if (message != null) {
                    return message;
                }
            }
            return null;
        }, discarded -> {
            lock.lock();
            try {
                unread = discarded;
                unreadPosition = position;
                position = previous;
            } finally {
                lock.unlock();
            }
        });
    }

    @Override
    public AvroMessiCursor currentPosition() {
        async.settle();
        lock.lock();
        try {
            AvroMessiCursor.Builder cursor = shard.cursorOf();
            if (position.sequence() != null) {
                cursor.providerSequenceNumber(Long.toString(position.sequence()));
            }
            if (position.ulid() != null) {
                cursor.ulid(position.ulid());
            }
            return cursor.inclusive(position.inclusive()).build();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void seek(long timestamp) {
        async.settle();
        lock.lock();
        try {
            requireOpen();
            closeReader();
            unread = null;
            fromUlid(MessiULIDUtils.beginningOf(Math.max(0, timestamp)), true);
        } catch (IOException e) {
            throw new MessiException("Seeking in topic " + topic() + " failed", e);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public AvroMessiShard shard() {
        return shard;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        closed = true;
        client.wake();
        async.cancelAndClose();
        lock.lock();
        try {
            closeReader();
        } finally {
            lock.unlock();
        }
        shard.closed(this);
    }

    private void closeReader() {
        if (reader != null) {
            reader.close();
            reader = null;
        }
    }

    private void requireOpen() {
        if (closed) {
            throw new MessiClosedException("The consumer is closed");
        }
    }
}
