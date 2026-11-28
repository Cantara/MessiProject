package no.cantara.messi.memory;

import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiNoSuchExternalIdException;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiSerialExecutor;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public class MemoryMessiStreamingConsumer implements MessiStreamingConsumer {

    /**
     * Where the consumer is. {@code index} is the next log entry to look at. While {@code from} is set, entries are
     * skipped until one reaches it. {@code ulid} and {@code inclusive} describe the same position for a checkpoint.
     */
    private static final class Position {
        int index;
        ULID.Value from;
        boolean fromInclusive;
        ULID.Value ulid;
        boolean inclusive;

        Position copy() {
            Position copy = new Position();
            copy.index = index;
            copy.from = from;
            copy.fromInclusive = fromInclusive;
            copy.ulid = ulid;
            copy.inclusive = inclusive;
            return copy;
        }
    }

    private final MemoryMessiShard shard;
    private final MemoryShardData data;
    private final Consumer<AutoCloseable> closeAction;
    private final MessiSerialExecutor async;
    private volatile boolean closed;
    private Position position; // guarded by data.lock
    private Position previous; // guarded by data.lock

    MemoryMessiStreamingConsumer(MemoryMessiShard shard, MemoryShardData data, MemoryMessiCursor cursor, Consumer<AutoCloseable> closeAction) {
        this.shard = shard;
        this.data = data;
        this.closeAction = closeAction;
        this.async = new MessiSerialExecutor("messi-memory-consumer-" + shard.topic().name() + "-" + data.id);
        data.lock.lock();
        try {
            this.position = resolve(cursor);
        } finally {
            data.lock.unlock();
        }
    }

    private Position resolve(MemoryMessiCursor cursor) {
        switch (cursor.type) {
            case OLDEST_RETAINED:
                return atIndex(0);
            case NOW:
                return atIndex(data.log.size());
            case AT_ULID:
                return atUlid(cursor.ulid, cursor.inclusive);
            case AT_PROVIDER_SEQUENCE:
                return atUlid(ULID.parseULID(cursor.sequenceNumber), cursor.inclusive);
            case AT_PROVIDER_TIME:
                return from(MessiULIDUtils.beginningOf(cursor.timestamp.toEpochMilli() + (cursor.inclusive ? 0 : 1)), true);
            case AT_EXTERNAL_ID:
                return atExternalId(cursor);
            default:
                throw new IllegalStateException("Unknown cursor type: " + cursor.type);
        }
    }

    private Position atIndex(int index) {
        Position position = new Position();
        position.index = index;
        position.ulid = index == 0 ? MessiULIDUtils.beginningOfTime() : data.ulidAt(index - 1);
        position.inclusive = index == 0;
        return position;
    }

    private Position atUlid(ULID.Value ulid, boolean inclusive) {
        Integer index = data.indexOf(ulid);
        if (index == null) {
            return from(ulid, inclusive);
        }
        Position position = new Position();
        position.index = inclusive ? index : index + 1;
        position.ulid = ulid;
        position.inclusive = inclusive;
        return position;
    }

    private Position from(ULID.Value ulid, boolean inclusive) {
        Position position = new Position();
        position.from = ulid;
        position.fromInclusive = inclusive;
        position.ulid = ulid;
        position.inclusive = inclusive;
        return position;
    }

    private Position atExternalId(MemoryMessiCursor cursor) {
        long from = cursor.externalIdTimestamp.toEpochMilli() - cursor.externalIdTimestampTolerance.toMillis();
        long to = cursor.externalIdTimestamp.toEpochMilli() + cursor.externalIdTimestampTolerance.toMillis();
        for (int i = 0; i < data.log.size(); i++) {
            long timestamp = data.ulidAt(i).timestamp();
            if (timestamp >= from && timestamp <= to && cursor.externalId.equals(data.log.get(i).getExternalId())) {
                Position position = new Position();
                position.index = cursor.inclusive ? i : i + 1;
                position.ulid = data.ulidAt(i);
                position.inclusive = cursor.inclusive;
                return position;
            }
        }
        throw new MessiNoSuchExternalIdException("externalId not found: " + cursor.externalId);
    }

    @Override
    public String topic() {
        return shard.topic().name();
    }

    @Override
    public MessiMessage receive(int timeout, TimeUnit unit) throws InterruptedException, MessiClosedException {
        long remaining = unit.toNanos(timeout);
        async.settle();
        data.lock.lockInterruptibly();
        try {
            while (true) {
                if (closed) {
                    throw new MessiClosedException("The consumer is closed");
                }
                MessiMessage message = poll();
                if (message != null) {
                    return message;
                }
                if (remaining <= 0) {
                    return null;
                }
                remaining = data.changed.awaitNanos(remaining);
            }
        } finally {
            data.lock.unlock();
        }
    }

    private MessiMessage poll() {
        while (position.index < data.log.size()) {
            ULID.Value ulid = data.ulidAt(position.index);
            if (position.from != null) {
                int comparison = ulid.compareTo(position.from);
                if (comparison < 0 || (comparison == 0 && !position.fromInclusive)) {
                    position.index++;
                    continue;
                }
            }
            previous = position.copy();
            MessiMessage message = data.log.get(position.index);
            position.index++;
            position.from = null;
            position.ulid = ulid;
            position.inclusive = false;
            return message;
        }
        return null;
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
            data.lock.lock();
            try {
                position = previous;
            } finally {
                data.lock.unlock();
            }
        });
    }

    @Override
    public MemoryMessiCursor currentPosition() {
        async.settle();
        data.lock.lock();
        try {
            return shard.cursorOf().ulid(position.ulid).inclusive(position.inclusive).build();
        } finally {
            data.lock.unlock();
        }
    }

    @Override
    public void seek(long timestamp) {
        async.settle();
        data.lock.lock();
        try {
            position = from(MessiULIDUtils.beginningOf(timestamp), true);
        } finally {
            data.lock.unlock();
        }
    }

    @Override
    public MemoryMessiShard shard() {
        return shard;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        closed = true;
        data.wakeAll();
        async.cancelAndClose();
        closeAction.accept(this);
    }
}
