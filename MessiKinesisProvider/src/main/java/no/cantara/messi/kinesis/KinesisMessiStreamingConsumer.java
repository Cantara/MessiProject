package no.cantara.messi.kinesis;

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

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiPredicate;
import java.util.function.Consumer;

/**
 * Reads one lineage of shards. After a split it reads the new shards side by side: the order holds per partition key.
 * It asks Kinesis only while someone is receiving, so it has no threads or schedules of its own apart from the one that
 * serves {@code receiveAsync}.
 */
public class KinesisMessiStreamingConsumer implements MessiStreamingConsumer {

    /**
     * How far from the time of its ULID a ULID cursor looks for the message.
     */
    static final long ULID_SEARCH_MILLIS = TimeUnit.MINUTES.toMillis(1);
    // a record arrives after its ULID was made, by the time it takes to send it
    private static final long ARRIVAL_LAG_MILLIS = TimeUnit.SECONDS.toMillis(30);

    private final KinesisMessiShard shard;
    private final KinesisStream stream;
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
        this.onClose = onClose;
        this.async = new MessiSerialExecutor("messi-kinesis-consumer-" + shard.topic().name() + "-" + shard.id());
        try {
            this.reader = start(cursor);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MessiException("Interrupted while positioning a consumer of " + stream.name, e);
        }
    }

    private KinesisReader reader(Map<String, KinesisPosition> start, long notBefore) throws InterruptedException {
        KinesisMessiClient client = shard.topic().client();
        return new KinesisReader(client.kinesis, stream, client.settings.pollIntervalMillis(), skipped, start, notBefore);
    }

    private KinesisReader start(KinesisMessiCursor cursor) throws InterruptedException {
        String lineage = shard.id();
        if (cursor.positions != null) {
            return reader(checked(cursor.positions, cursor.ofMessage), 0);
        }
        switch (cursor.type) {
            case OLDEST_RETAINED:
                return reader(Map.of(lineage, KinesisPosition.OLDEST), 0);
            case NOW:
                return reader(openShards(lineage), 0);
            case AT_PROVIDER_TIME: {
                long from = cursor.timestamp.toEpochMilli() + (cursor.inclusive ? 0 : 1);
                return reader(Map.of(lineage, KinesisPosition.time(from)), from);
            }
            case AT_PROVIDER_SEQUENCE:
                return reader(Map.of(lineage, KinesisPosition.at(cursor.sequenceNumber, cursor.inclusive)), 0);
            case AT_ULID:
                return atUlid(cursor.ulid, cursor.inclusive);
            case AT_EXTERNAL_ID:
                return atExternalId(cursor);
            default:
                throw new IllegalStateException("Unknown cursor type: " + cursor.type);
        }
    }

    /**
     * The shards of the lineage that still take records.
     */
    private Map<String, KinesisPosition> openShards(String lineage) {
        Map<String, Shard> shards = stream.allShards();
        Map<String, KinesisPosition> open = new LinkedHashMap<>();
        collectOpen(shards, lineage, open);
        if (!shards.containsKey(lineage)) {
            KinesisStream.childrenOf(shards, lineage).forEach(child -> collectOpen(shards, child, open));
        }
        return open;
    }

    private static void collectOpen(Map<String, Shard> shards, String shardId, Map<String, KinesisPosition> into) {
        Shard found = shards.get(shardId);
        if (found == null) {
            return;
        }
        if (KinesisStream.isOpen(found)) {
            into.put(shardId, KinesisPosition.LATEST);
        } else {
            KinesisStream.childrenOf(shards, shardId).forEach(child -> collectOpen(shards, child, into));
        }
    }

    /**
     * Refuse positions of other lineages. The cursor of a message in a shard that came from a split says nothing about
     * the other new shards: they are read from their start, so that nothing is lost. The position of a consumer says
     * everything.
     */
    private Map<String, KinesisPosition> checked(Map<String, KinesisPosition> positions, boolean ofMessage) {
        Map<String, Shard> shards = stream.allShards();
        String lineage = shard.id();
        for (String shardId : positions.keySet()) {
            if (shards.containsKey(shardId) && shards.containsKey(lineage) && !isInLineage(shards, shardId, lineage)) {
                throw new MessiNotCompatibleCursorException(
                        "Shard " + shardId + " of the cursor is not part of shard " + lineage);
            }
        }
        if (!ofMessage) {
            return positions;
        }
        String node = positions.keySet().iterator().next();
        Map<String, KinesisPosition> frontier = new LinkedHashMap<>(positions);
        while (!node.equals(lineage) && shards.containsKey(node) && shards.containsKey(lineage)) {
            String parent = shards.get(node).parentShardId();
            for (String sibling : KinesisStream.childrenOf(shards, parent)) {
                if (!sibling.equals(node)) {
                    frontier.put(sibling, KinesisPosition.OLDEST);
                }
            }
            node = parent;
        }
        return frontier;
    }

    private static boolean isInLineage(Map<String, Shard> shards, String shardId, String lineage) {
        String node = shardId;
        while (node != null) {
            if (node.equals(lineage)) {
                return true;
            }
            Shard found = shards.get(node);
            node = found == null ? null : found.parentShardId();
        }
        return false;
    }

    private KinesisReader atUlid(ULID.Value ulid, boolean inclusive) throws InterruptedException {
        long from = Math.max(1, ulid.timestamp() - ULID_SEARCH_MILLIS);
        KinesisReader scan = reader(Map.of(shard.id(), KinesisPosition.time(from)), 0);
        long until = ulid.timestamp() + ULID_SEARCH_MILLIS;
        Map<String, KinesisPosition> firstLater = null;
        Map<String, KinesisPosition> found = null;
        KinesisReader.Fetched fetched;
        while (found == null && (fetched = next(scan, until)) != null) {
            int comparison = MessiULIDUtils.toUlid(fetched.message().getUlid()).compareTo(ulid);
            if (comparison == 0) {
                found = positionsWith(scan, fetched, inclusive);
            } else if (comparison > 0 && firstLater == null) {
                firstLater = positionsWith(scan, fetched, true);
            }
        }
        if (found != null) {
            return reader(found, 0);
        }
        if (firstLater != null) {
            return reader(firstLater, 0);
        }
        fromUlid = ulid; // nothing that late yet
        return reader(scan.positions(), 0);
    }

    private KinesisReader atExternalId(KinesisMessiCursor cursor) throws InterruptedException {
        long from = cursor.externalIdTimestamp.minus(cursor.externalIdTimestampTolerance).toEpochMilli();
        long to = cursor.externalIdTimestamp.plus(cursor.externalIdTimestampTolerance).toEpochMilli();
        KinesisReader scan = reader(Map.of(shard.id(), KinesisPosition.time(Math.max(1, from))), 0);
        BiPredicate<MessiMessage, Long> matches = (message, timestamp) ->
                timestamp >= from && timestamp <= to && cursor.externalId.equals(message.getExternalId());
        while (true) {
            KinesisReader.Fetched fetched = next(scan, to);
            if (fetched == null) {
                throw new MessiNoSuchExternalIdException("externalId not found: " + cursor.externalId);
            }
            if (matches.test(fetched.message(), MessiULIDUtils.toUlid(fetched.message().getUlid()).timestamp())) {
                return reader(positionsWith(scan, fetched, cursor.inclusive), 0);
            }
        }
    }

    /**
     * The positions of a search that stopped at a record, moved to just before or after it.
     */
    private static Map<String, KinesisPosition> positionsWith(KinesisReader scan, KinesisReader.Fetched fetched,
                                                              boolean inclusive) {
        Map<String, KinesisPosition> positions = scan.positions();
        positions.put(fetched.shardId(), KinesisPosition.at(fetched.sequenceNumber(), inclusive));
        return positions;
    }

    /**
     * @return the next record of a search, or null when the stream or the time window has been read to its end
     */
    private static KinesisReader.Fetched next(KinesisReader scan, long until) throws InterruptedException {
        while (true) {
            KinesisReader.Fetched fetched = scan.take();
            if (fetched != null) {
                return fetched.arrival() > until + ARRIVAL_LAG_MILLIS ? null : fetched;
            }
            if (scan.isCaughtUp()) {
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
            reader = reader(Map.of(shard.id(), KinesisPosition.time(Math.max(0, timestamp))), Math.max(0, timestamp));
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
