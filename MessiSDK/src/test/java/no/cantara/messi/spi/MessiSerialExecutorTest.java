package no.cantara.messi.spi;

import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

public class MessiSerialExecutorTest {

    private final List<String> done = Collections.synchronizedList(new ArrayList<>());

    @BeforeMethod
    public void forget() {
        done.clear();
    }

    private CompletableFuture<Object> submit(MessiSerialExecutor executor, String name, CountDownLatch gate) {
        return executor.submit(stop -> {
            if (gate != null) {
                assertTrue(gate.await(10, TimeUnit.SECONDS));
            }
            done.add(name);
            return null;
        }, null);
    }

    private static void openSoon(CountDownLatch gate) {
        new Thread(() -> {
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            gate.countDown();
        }).start();
    }

    @Test
    public void thatAwaitSubmittedWaitsForEarlierTasks() throws Exception {
        MessiSerialExecutor executor = new MessiSerialExecutor("test");
        CountDownLatch gate = new CountDownLatch(1);
        submit(executor, "a", gate);
        openSoon(gate);
        executor.awaitSubmitted();
        assertEquals(done, List.of("a"));
        executor.drainAndClose();
        executor.awaitSubmitted(); // nothing to wait for
    }

    @Test
    public void thatDrainingFromACallbackRunsWhatWasAccepted() throws Exception {
        MessiSerialExecutor executor = new MessiSerialExecutor("test");
        CountDownLatch gate = new CountDownLatch(1);
        CompletableFuture<Object> first = submit(executor, "a", gate);
        CompletableFuture<Object> second = submit(executor, "b", null);
        CompletableFuture<Void> closed = first.thenRun(() -> {
            executor.drainAndClose();
            done.add("closed");
        });
        gate.countDown();
        closed.get(10, TimeUnit.SECONDS);
        second.get(10, TimeUnit.SECONDS);
        assertEquals(done, List.of("a", "b", "closed"));
    }

    @Test
    public void thatAnInterruptDoesNotCutDrainingShort() {
        MessiSerialExecutor executor = new MessiSerialExecutor("test");
        CountDownLatch gate = new CountDownLatch(1);
        submit(executor, "a", gate);
        submit(executor, "b", null);
        openSoon(gate);
        Thread.currentThread().interrupt();
        executor.drainAndClose();
        assertTrue(Thread.interrupted(), "the interrupt is kept");
        assertEquals(done, List.of("a", "b"));
    }
}
