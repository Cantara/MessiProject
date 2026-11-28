package no.cantara.messi.spi;

import no.cantara.messi.api.MessiClosedException;

import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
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
    private ThreadPoolExecutor executor;
    private volatile Thread thread;
    private volatile boolean closed;
    private final Object running = new Object();
    private CompletableFuture<?> runningFuture; // guarded by running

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
            executor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(), runnable -> {
                Thread t = new Thread(runnable, name);
                t.setDaemon(true);
                thread = t;
                return t;
            });
        }
        pending.add(future);
        future.whenComplete((v, t) -> pending.remove(future));
        executor.execute(() -> run(task, onDiscard, future));
        return future;
    }

    private <T> void run(Task<T> task, Consumer<T> onDiscard, CompletableFuture<T> future) {
        setRunning(future);
        try {
            if (future.isDone()) {
                return;
            }
            T result = task.run(future::isDone);
            if (!future.complete(result) && result != null && onDiscard != null) {
                onDiscard.accept(result);
            }
        } catch (Throwable t) {
            setRunning(null); // nothing to take back, so settle() need not wait for what the failure sets off
            future.completeExceptionally(t);
        } finally {
            setRunning(null);
        }
    }

    private void setRunning(CompletableFuture<?> future) {
        synchronized (running) {
            runningFuture = future;
            running.notifyAll();
        }
    }

    /**
     * Wait until a task whose future was cancelled has stopped and given back what it took. A consumer calls this
     * before it looks at its position, so that a call that follows a cancel sees the position without the cancelled
     * receive. Returns at once on the executor's own thread.
     */
    public void settle() {
        if (Thread.currentThread() == thread) {
            return;
        }
        boolean interrupted = false;
        synchronized (running) {
            while (runningFuture != null && runningFuture.isCompletedExceptionally()) {
                try {
                    running.wait();
                } catch (InterruptedException e) {
                    interrupted = true; // the wait is short: the task polls its stop signal
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Wait until what was submitted before this call has run, so that a synchronous publish does not overtake
     * asynchronous ones. Returns at once on the executor's own thread.
     */
    public void awaitSubmitted() throws InterruptedException {
        Future<?> marker;
        synchronized (this) {
            if (executor == null || Thread.currentThread() == thread) {
                return;
            }
            try {
                marker = executor.submit(() -> {
                });
            } catch (RejectedExecutionException e) {
                return; // closed: close() waits for what was accepted
            }
        }
        try {
            marker.get();
        } catch (ExecutionException e) {
            throw new IllegalStateException(e); // the marker does nothing
        }
    }

    /**
     * Fail what is waiting with {@link MessiClosedException} and take nothing more, without waiting. For closing
     * several consumers at once: cancel each, then {@link #cancelAndClose()} each.
     */
    public void cancel() {
        ThreadPoolExecutor toStop;
        synchronized (this) {
            closed = true;
            toStop = executor;
        }
        for (CompletableFuture<?> future : pending) {
            future.completeExceptionally(new MessiClosedException(name + " was closed"));
        }
        if (toStop != null) {
            toStop.shutdown();
        }
    }

    /**
     * Fail what is waiting with {@link MessiClosedException} and stop. For consumers.
     */
    public void cancelAndClose() {
        cancelAndClose(5, TimeUnit.SECONDS);
    }

    /**
     * As {@link #cancelAndClose()}, waiting at most the given time for a task that is running.
     */
    public void cancelAndClose(long timeout, TimeUnit unit) {
        cancel();
        ThreadPoolExecutor toStop;
        synchronized (this) {
            toStop = executor;
        }
        if (toStop == null || Thread.currentThread() == thread) {
            return; // closed from one of the tasks, or from an action attached to its future
        }
        try {
            if (!toStop.awaitTermination(timeout, unit)) {
                toStop.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Let what was submitted finish, then stop. For producers. An interrupt does not end the wait: what was accepted
     * is not to be dropped. Called from one of the tasks, or from an action attached to its future, it runs the others
     * itself.
     */
    public void drainAndClose() {
        ThreadPoolExecutor toStop;
        synchronized (this) {
            closed = true;
            toStop = executor;
        }
        if (toStop == null) {
            return;
        }
        toStop.shutdown();
        if (Thread.currentThread() == thread) {
            for (Runnable queued = toStop.getQueue().poll(); queued != null; queued = toStop.getQueue().poll()) {
                queued.run();
            }
            return;
        }
        boolean interrupted = false;
        while (true) {
            try {
                if (toStop.awaitTermination(1, TimeUnit.DAYS)) {
                    break;
                }
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
