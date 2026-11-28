package no.cantara.messi.api;

import de.huxhorn.sulky.ulid.ULID;
import org.testng.annotations.Test;

import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

public class MessiULIDUtilsTest {

    final ULID generator = new ULID();

    @Test
    public void thatTheNextUlidIsGreater() {
        ULID.Value previous = generator.nextValue(System.currentTimeMillis() - 1_000);
        assertTrue(MessiULIDUtils.nextMonotonicUlid(generator, previous).compareTo(previous) > 0);
    }

    @Test(timeOut = 5_000)
    public void thatAPreviousUlidInTheFutureIsFollowedWithoutWaiting() {
        ULID.Value previous = generator.nextValue(System.currentTimeMillis() + 60_000);
        ULID.Value next = MessiULIDUtils.nextMonotonicUlid(generator, previous);
        assertTrue(next.compareTo(previous) > 0);
        assertTrue(next.timestamp() >= previous.timestamp());
    }

    @Test
    public void thatManyUlidsInARowIncrease() {
        ULID.Value previous = MessiULIDUtils.beginningOfTime();
        for (int i = 0; i < 100_000; i++) {
            ULID.Value next = MessiULIDUtils.nextMonotonicUlid(generator, previous);
            assertTrue(next.compareTo(previous) > 0);
            previous = next;
        }
    }

    @Test
    public void thatTheFutureToleranceIsEnforced() {
        MessiULIDUtils.requireNotInTheFuture(generator.nextValue(System.currentTimeMillis() + 1_000), 30_000);
        assertThrows(IllegalArgumentException.class, () ->
                MessiULIDUtils.requireNotInTheFuture(generator.nextValue(System.currentTimeMillis() + 60_000), 30_000));
    }
}
