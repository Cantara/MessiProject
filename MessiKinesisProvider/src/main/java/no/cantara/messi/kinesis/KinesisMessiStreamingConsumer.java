package no.cantara.messi.kinesis;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiNoSuchExternalIdException;
import no.cantara.messi.api.MessiNotCompatibleCursorException;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiSerialExecutor;
import software.amazon.awssdk.services.kinesis.model.Shard;

import java.math.BigInteger;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Reads one shard of Messi. Where it has several Kinesis shards, it reads them side by side: the order holds per
 * partition key.
 * It asks Kinesis only while someone is receiving, so it has no threads or schedules of its own apart from the one that
 * serves {@code receiveAsync}.
 */
public class KinesisMessiStreamingConsumer implements MessiStreamingConsumer {

    private static final Logger log = LoggerFactory.getLogger(KinesisMessiStreamingConsumer.class);

    /**
     * How far from the time of its ULID a ULID cursor looks for the message.
     */
    static final long ULID_SEARCH_MILLIS = TimeUnit.MINUTES.toMillis(1);
    // a record arrives after its ULID was made, by the time it takes to send it
    private static final long ARRIVAL_LAG_MILLIS = TimeUnit.SECONDS.toMillis(30);
    private static final long SEARCH_PAST_BEGINNING_MILLIS = TimeUnit.MINUTES.toMillis(1); // more than clocks differ

    private final KinesisMessiShard shard;
    private final KinesisStream stream;
    private final KinesisSlice slice;
    private final Consumer<KinesisMessiStreamingConsumer> onClose;
    private final MessiSerialExecutor async;
    private final AtomicLong skipped = new AtomicLong();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private volatile boolean closed;
    private KinesisReader reader; // guarded by lock
    private ULID.Value fromUlid; // until a message reaches it, earlier ones are skipped; guarded by lock
    private KinesisReader.Fetched lastTaken; // guarded by lock

    KinesisMessiStreamingConsumer(KinesisMessiShard shard, KinesisStream stream, KinesisMessiCursor cursor,
                                  Consumer<KinesisMessiStreamingConsumer> onClose) {
        this.shard = shard;
        this.stream = stream;
        this.slice = shard.slice();
        this.onClose = onClose;
        this.async = new MessiSerialExecutor("messi-kinesis-consumer-" + shard.topic().name() + "-" + shard.id());
        try {
            this.reader = start(cursor);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MessiException("Interrupted while positioning a consumer of " + stream.name, e);
        }
    }

    private KinesisShardGraph graph() {
        return new KinesisShardGraph(stream.allShards(), slice);
    }

    private KinesisReader reader(KinesisShardGraph graph, Map<String, KinesisPosition> start, long notBefore)
            throws InterruptedException {
        KinesisMessiClient client = shard.topic().client();
        return new KinesisReader(client.kinesis, stream, slice, client.settings.pollIntervalMillis(), skipped,
                graph, start, notBefore);
    }

    /**
     * From the oldest retained shards at the position.
     */
    private KinesisReader readerOfAll(KinesisPosition position, long notBefore) throws InterruptedException {
        KinesisShardGraph graph = graph();
        return reader(graph, graph.complete(Map.of(), position), notBefore);
    }

    private KinesisReader start(KinesisMessiCursor cursor) throws InterruptedException {
        if (cursor.positions != null) {
            return resume(cursor);
        }
        switch (cursor.type) {
            case OLDEST_RETAINED:
                return readerOfAll(KinesisPosition.OLDEST, 0);
            case NOW: {
                KinesisShardGraph graph = graph();
                Map<String, KinesisPosition> open = new LinkedHashMap<>();
                graph.openShards().forEach(shardId -> open.put(shardId, KinesisPosition.LATEST));
                return reader(graph, open, 0);
            }
            case AT_PROVIDER_TIME: {
                long from = cursor.timestamp.toEpochMilli() + (cursor.inclusive ? 0 : 1);
                return readerOfAll(KinesisPosition.time(from), from);
            }
            case AT_PROVIDER_SEQUENCE:
                return atSequenceNumber(cursor.sequenceNumber, cursor.inclusive);
            case AT_ULID:
                return atUlid(cursor.ulid, cursor.inclusive);
            case AT_EXTERNAL_ID:
                return atExternalId(cursor);
            default:
                throw new IllegalStateException("Unknown cursor type: " + cursor.type);
        }
    }

    /**
     * The positions of a checkpoint, or of the cursor of a message. A shard that is no longer retained is left out,
     * and those that followed it are read from their start. The cursor of a message says nothing about the shards
     * beside its own: they are read from the time the message arrived.
     */
    private KinesisReader resume(KinesisMessiCursor cursor) throws InterruptedException {
        KinesisShardGraph graph = graph();
        Map<String, KinesisPosition> positions = new LinkedHashMap<>();
        cursor.positions.forEach((shardId, position) -> {
            if (graph.isRelevant(shardId)) {
                positions.put(shardId, position);
            } else if (graph.isRetained(shardId) || !graph.mayHaveExpired(shardId)) {
                throw new MessiNotCompatibleCursorException(
                        "Shard " + shardId + " of the cursor is not part of shard " + shard.id() + " of " + stream.name);
            } else {
                log.warn("Shard {} of {} has expired; continuing with the shards that followed it", shardId, stream.name);
            }
        });
        KinesisPosition otherwise = cursor.messageTime > 0
                ? KinesisPosition.time(cursor.messageTime)
                : KinesisPosition.OLDEST;
        return reader(graph, graph.complete(positions, otherwise), 0);
    }

    private KinesisReader atSequenceNumber(String sequenceNumber, boolean inclusive) throws InterruptedException {
        KinesisShardGraph graph = graph();
        KinesisSequenceNumber at = KinesisSequenceNumber.parse(sequenceNumber);
        List<String> shards;
        BigInteger number;
        try {
            number = new BigInteger(at.number());
        } catch (NumberFormatException e) {
            throw new MessiNotCompatibleCursorException("Not a Kinesis sequence number: " + sequenceNumber, e);
        }
        if (at.kinesisShardId() == null) {
            shards = graph.shardsOfSequenceNumber(number);
        } else {
            shards = graph.isRelevant(at.kinesisShardId()) ? List.of(at.kinesisShardId()) : List.of();
        }
        if (shards.size() != 1) {
            throw new MessiNotCompatibleCursorException("The sequence number " + sequenceNumber + " is of "
                    + shards.size() + " Kinesis shards of shard " + shard.id() + " of " + stream.name);
        }
        return reader(graph, graph.complete(Map.of(shards.get(0), KinesisPosition.at(at.number(), inclusive)),
                KinesisPosition.OLDEST), 0);
    }

    /**
     * Starts at the earliest record with the ULID; if there is none, at the earliest with a later one.
     */
    private KinesisReader atUlid(ULID.Value ulid, boolean inclusive) throws InterruptedException {
        long from = Math.max(1, ulid.timestamp() - ULID_SEARCH_MILLIS);
        long until = ulid.timestamp() + ULID_SEARCH_MILLIS + ARRIVAL_LAG_MILLIS;
        KinesisReader scan = readerOfAll(KinesisPosition.time(from), 0);
        KinesisReader.Fetched exact = null;
        KinesisReader.Fetched later = null;
        KinesisReader.Fetched fetched;
        long begun = System.currentTimeMillis();
        while ((fetched = next(scan)) != null) {
            if (fetched.arrival() > begun + SEARCH_PAST_BEGINNING_MILLIS) {
                scan.drop(fetched.shardId());
                continue;
            }
            if (exact != null && fetched.arrival() > exact.arrival()
                    || later != null && fetched.arrival() > Math.max(until, later.arrival())) {
                scan.drop(fetched.shardId()); // nothing better follows in this shard
                continue;
            }
            int comparison = MessiULIDUtils.toUlid(fetched.message().getUlid()).compareTo(ulid);
            if (comparison == 0) {
                exact = earlier(exact, fetched);
            } else if (comparison > 0) {
                later = earlier(later, fetched);
            }
        }
        if (exact != null) {
            return at(exact, inclusive);
        }
        if (later != null) {
            return at(later, true);
        }
        fromUlid = ulid; // nothing that late yet
        return reader(graph(), scan.positions(), 0);
    }

    private KinesisReader atExternalId(KinesisMessiCursor cursor) throws InterruptedException {
        long from = cursor.externalIdTimestamp.minus(cursor.externalIdTimestampTolerance).toEpochMilli();
        long to = cursor.externalIdTimestamp.plus(cursor.externalIdTimestampTolerance).toEpochMilli();
        KinesisReader scan = readerOfAll(KinesisPosition.time(Math.max(1, from)), 0);
        KinesisReader.Fetched found = null;
        KinesisReader.Fetched fetched;
        long end = Math.min(to + ARRIVAL_LAG_MILLIS, System.currentTimeMillis() + SEARCH_PAST_BEGINNING_MILLIS);
        while ((fetched = next(scan)) != null) {
            if (fetched.arrival() > end || found != null && fetched.arrival() > found.arrival()) {
                scan.drop(fetched.shardId());
                continue;
            }
            long timestamp = MessiULIDUtils.toUlid(fetched.message().getUlid()).timestamp();
            if (timestamp >= from && timestamp <= to && cursor.externalId.equals(fetched.message().getExternalId())) {
                found = earlier(found, fetched);
            }
        }
        if (found == null) {
            throw new MessiNoSuchExternalIdException("externalId not found: " + cursor.externalId);
        }
        return at(found, cursor.inclusive);
    }

    private static KinesisReader.Fetched earlier(KinesisReader.Fetched best, KinesisReader.Fetched candidate) {
        return best == null || candidate.arrival() < best.arrival() ? candidate : best;
    }

    /**
     * At a record that a search found.
     */
    private KinesisReader at(KinesisReader.Fetched found, boolean inclusive) throws InterruptedException {
        KinesisShardGraph graph = graph();
        return reader(graph, graph.complete(Map.of(found.shardId(), KinesisPosition.at(found.sequenceNumber(), inclusive)),
                KinesisPosition.time(found.arrival())), 0);
    }

    /**
     * @return the next record of a search, or null when all there was has been read
     */
    private static KinesisReader.Fetched next(KinesisReader scan) throws InterruptedException {
        while (true) {
            KinesisReader.Fetched fetched = scan.take();
            if (fetched != null) {
                return fetched;
            }
            if (scan.isSearched()) {
                return null;
            }
            if (!scan.fetch()) {
                TimeUnit.NANOSECONDS.sleep(Math.max(0, scan.nanosUntilNextRequest()));
            }
        }
    }

    @Override
    public String topic() {
        return shard.topic().name();
    }

    @Override
    public MessiMessage receive(int timeout, TimeUnit unit) throws InterruptedException, MessiClosedException {
        long deadline = System.nanoTime() + unit.toNanos(Math.max(0, timeout)); // compared by difference: may wrap
        async.settle();
        lock.lockInterruptibly();
        try {
            while (true) {
                requireOpen();
                MessiMessage message = take();
                if (message != null) {
                    return message;
                }
                if (reader.fetch()) {
                    if (deadline - System.nanoTime() <= 0) {
                        return take();
                    }
                    continue;
                }
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    return null;
                }
                changed.awaitNanos(Math.min(remaining, Math.max(1, reader.nanosUntilNextRequest())));
            }
        } finally {
            lock.unlock();
        }
    }

    private MessiMessage take() {
        while (true) {
            KinesisReader.Fetched fetched = reader.take();
            if (fetched == null) {
                return null;
            }
            if (fromUlid != null && MessiULIDUtils.toUlid(fetched.message().getUlid()).compareTo(fromUlid) < 0) {
                continue;
            }
            fromUlid = null;
            lastTaken = fetched;
            return fetched.message();
        }
    }

    private void requireOpen() {
        if (closed) {
            throw new MessiClosedException("The consumer is closed");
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
        }, unread -> {
            lock.lock();
            try {
                if (lastTaken != null && lastTaken.message() == unread) {
                    reader.untake(lastTaken);
                    lastTaken = null;
                }
            } finally {
                lock.unlock();
            }
        });
    }

    @Override
    public KinesisMessiCursor currentPosition() {
        async.settle();
        lock.lock();
        try {
            return new KinesisMessiCursor(shard.id(), reader.positions());
        } finally {
            lock.unlock();
        }
    }

    /**
     * By the time records arrived at Kinesis.
     */
    @Override
    public void seek(long timestamp) {
        async.settle();
        lock.lock();
        try {
            requireOpen();
            reader = readerOfAll(KinesisPosition.time(Math.max(0, timestamp)), Math.max(0, timestamp));
            fromUlid = null;
            lastTaken = null;
            changed.signalAll();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MessiException("Interrupted while seeking in " + stream.name, e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * @return the number of records this consumer skipped because they were not Messi messages
     */
    public long skippedRecords() {
        return skipped.get();
    }

    @Override
    public KinesisMessiShard shard() {
        return shard;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        closed = true;
        lock.lock(); // after a request under way, if any
        try {
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        async.cancelAndClose();
        onClose.accept(this);
    }
}
