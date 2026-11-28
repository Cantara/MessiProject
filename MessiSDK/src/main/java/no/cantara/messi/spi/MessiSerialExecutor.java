package no.cantara.messi.spi;

import no.cantara.messi.api.MessiClosedException;

import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * One thread per owner, started when first used, that runs its asynchronous calls in the order they were made. Used for
 * {@code receiveAsync} and {@code publishAsync}.
 */
public final class MessiSerialExecutor {

    /**
     * A task that gives up when {@code stop} turns true, and then returns {@code null}.
     */
    @FunctionalInterface
    public interface Task<T> {
        T run(BooleanSupplier stop) throws Exception;
    }

    private final String name;
    private final Set<CompletableFuture<?>> pending = ConcurrentHashMap.newKeySet();
    private ExecutorService executor;
    private Thread thread;
    private volatile boolean closed;

    public MessiSerialExecutor(String name) {
        this.name = name;
    }

    /**
     * @param task      the work
     * @param onDiscard called with a result nobody will get, because the future was cancelled while it was produced
     */
    public synchronized <T> CompletableFuture<T> submit(Task<T> task, Consumer<T> onDiscard) {
        CompletableFuture<T> future = new CompletableFuture<>();
        if (closed) {
            future.completeExceptionally(new MessiClosedException(name + " is closed"));
            return future;
        }
        if (executor == null) {
            executor = Executors.newSingleThreadExecutor(runnable -> {
                Thread t = new Thread(runnable, name);
                t.setDaemon(true);
                thread = t;
                return t;
            });
        }
        pending.add(future);
        future.whenComplete((v, t) -> pending.remove(future));
        executor.execute(() -> {
            if (future.isDone()) {
                return;
            }
            try {
                T result = task.run(future::isDone);
                if (!future.complete(result) && result != null && onDiscard != null) {
                    onDiscard.accept(result);
                }
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });
        return future;
    }

    /**
     * Fail what is waiting with {@link MessiClosedException} and stop. For consumers.
     */
    public void cancelAndClose() {
        ExecutorService toStop;
        synchronized (this) {
            closed = true;
            toStop = executor;
        }
        for (CompletableFuture<?> future : pending) {
            future.completeExceptionally(new MessiClosedException(name + " was closed"));
        }
        shutdownAndWait(toStop, 5);
    }

    /**
     * Let what was submitted finish, then stop. For producers.
     */
    public void drainAndClose() {
        ExecutorService toStop;
        synchronized (this) {
            closed = true;
            toStop = executor;
        }
        shutdownAndWait(toStop, Long.MAX_VALUE);
    }

    private void shutdownAndWait(ExecutorService toStop, long seconds) {
        if (toStop == null) {
            return;
        }
        toStop.shutdown();
        if (Thread.currentThread() == thread) {
            return; // closed from one of the tasks, or from an action attached to its future
        }
        try {
            if (!toStop.awaitTermination(seconds, TimeUnit.SECONDS)) {
                toStop.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
