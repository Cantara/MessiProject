package no.cantara.messi.api;

import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.protos.MessiUlid;

public class MessiULIDUtils {

    /**
     * How far ahead of the clock a ULID set by a caller may be before a producer refuses it.
     */
    public static final long DEFAULT_FUTURE_TOLERANCE_MILLIS = 30_000;

    public static ULID.Value toUlid(MessiUlid messiUlid) {
        return new ULID.Value(messiUlid.getMsb(), messiUlid.getLsb());
    }

    public static MessiUlid toMessiUlid(ULID.Value ulid) {
        return MessiUlid.newBuilder()
                .setMsb(ulid.getMostSignificantBits())
                .setLsb(ulid.getLeastSignificantBits())
                .build();
    }

    /**
     * Return the ULID.Value that represents beginning of a given timestamp. Be careful not to use these as "random"
     * IDs, these are intended for searching.
     *
     * @param timestamp the timestamp component of the returned ulid.
     * @return the beginning-of-time ulid
     */
    public static ULID.Value beginningOf(long timestamp) {
        return new ULID.Value((timestamp << 16) & 0xFFFFFFFFFFFF0000L, 0L);
    }

    /**
     * Return the ULID.Value that represents beginning of all time. Be careful not to use these as "random"
     * IDs, these are intended for searching.
     *
     * @return the beginning-of-time ulid
     */
    public static ULID.Value beginningOfTime() {
        return new ULID.Value(0, 0);
    }

    /**
     * Generate a ULID greater than the previous one. It has the time of the system clock and a random part. If the
     * previous ULID has the same time or a later one (the clock stepped back, or a caller supplied it), the result is
     * the previous ULID plus one. The call never waits.
     *
     * @param generator    the ulid generator
     * @param previousUlid the previous ulid in the sequence
     * @return the generated ulid
     */
    public static ULID.Value nextMonotonicUlid(ULID generator, ULID.Value previousUlid) {
        long now = System.currentTimeMillis();
        if (now > previousUlid.timestamp()) {
            return generator.nextValue(now);
        }
        return previousUlid.increment();
    }

    /**
     * @throws IllegalArgumentException if the ULID is further ahead of the clock than the tolerance
     */
    public static void requireNotInTheFuture(ULID.Value ulid, long toleranceMillis) {
        long ahead = ulid.timestamp() - System.currentTimeMillis();
        if (ahead > toleranceMillis) {
            throw new IllegalArgumentException(String.format("ULID %s is %d ms ahead of the clock, more than the %d ms allowed", ulid, ahead, toleranceMillis));
        }
    }
}
