package no.cantara.messi.memory;

import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiMessages;
import no.cantara.messi.spi.MessiUlidSequence;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * One shard: a log in publish order, and the state of its queue. Everything below {@code lock} is guarded by it.
 */
class MemoryShardData {

    static final String TECHNOLOGY = "memory";

    final String id;
    final MessiUlidSequence ulids;
    final ReentrantLock lock = new ReentrantLock();
    /**
     * Signalled when a message is appended, a queue entry is returned, or a consumer closes.
     */
    final Condition changed = lock.newCondition();

    final List<MessiMessage> log = new ArrayList<>();
    private final Map<ULID.Value, Integer> firstIndexByUlid = new HashMap<>();

    int queueNext;
    /**
     * Log index of every delivered and not yet acked message, with the {@link System#nanoTime()} at which it is
     * delivered again.
     */
    final TreeMap<Integer, Long> inFlight = new TreeMap<>();

    MemoryShardData(String id, long futureToleranceMillis) {
        this.id = id;
        this.ulids = new MessiUlidSequence(futureToleranceMillis, MessiULIDUtils.beginningOfTime());
    }

    void append(MessiMessage message) {
        lock.lock();
        try {
            ULID.Value ulid = ulids.assign(message);
            MessiMessage stored = MessiMessages.stored(message, ulid, TECHNOLOGY, id, ulid.toString(), System.currentTimeMillis());
            firstIndexByUlid.putIfAbsent(ulid, log.size());
            log.add(stored);
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    Integer indexOf(ULID.Value ulid) {
        return firstIndexByUlid.get(ulid);
    }

    ULID.Value ulidAt(int index) {
        return MessiULIDUtils.toUlid(log.get(index).getUlid());
    }

    void wakeAll() {
        lock.lock();
        try {
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }
}
