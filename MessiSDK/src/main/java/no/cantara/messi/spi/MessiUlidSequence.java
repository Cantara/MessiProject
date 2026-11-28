package no.cantara.messi.spi;

import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;

/**
 * Assigns the ULIDs of one shard. Every generated ULID is greater than all ULIDs the sequence has seen, so all
 * producers of a shard that share a sequence share one order. Thread-safe.
 */
public final class MessiUlidSequence {

    private final ULID generator = new ULID();
    private final long futureToleranceMillis;
    private ULID.Value greatest;

    public MessiUlidSequence() {
        this(MessiULIDUtils.DEFAULT_FUTURE_TOLERANCE_MILLIS, MessiULIDUtils.beginningOfTime());
    }

    /**
     * @param futureToleranceMillis how far ahead of the clock a caller's ULID may be
     * @param greatestStored        the greatest ULID already stored in the shard
     */
    public MessiUlidSequence(long futureToleranceMillis, ULID.Value greatestStored) {
        this.futureToleranceMillis = futureToleranceMillis;
        this.greatest = greatestStored;
    }

    /**
     * The ULID to store the message with: the caller's own if it set one, otherwise the next of the sequence.
     *
     * @throws IllegalArgumentException if the caller's ULID is too far in the future
     */
    public synchronized ULID.Value assign(MessiMessage message) {
        if (message.hasUlid()) {
            ULID.Value given = MessiULIDUtils.toUlid(message.getUlid());
            MessiULIDUtils.requireNotInTheFuture(given, futureToleranceMillis);
            if (given.compareTo(greatest) > 0) {
                greatest = given;
            }
            return given;
        }
        greatest = MessiULIDUtils.nextMonotonicUlid(generator, greatest);
        return greatest;
    }

    /**
     * Check a message before any message of its batch is stored.
     *
     * @throws IllegalArgumentException if the caller's ULID is too far in the future
     */
    public void validate(MessiMessage message) {
        if (message.hasUlid()) {
            MessiULIDUtils.requireNotInTheFuture(MessiULIDUtils.toUlid(message.getUlid()), futureToleranceMillis);
        }
    }

    /**
     * Take note of a ULID that is stored in the shard, written by someone else.
     */
    public synchronized void observe(ULID.Value stored) {
        if (stored.compareTo(greatest) > 0) {
            greatest = stored;
        }
    }

    public synchronized ULID.Value greatest() {
        return greatest;
    }
}
