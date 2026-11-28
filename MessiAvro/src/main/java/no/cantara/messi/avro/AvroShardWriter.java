package no.cantara.messi.avro;

import java.util.concurrent.ConcurrentHashMap;
import java.util.Set;
import no.cantara.messi.api.MessiClosedException;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiWriterConflictException;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiMessages;
import no.cantara.messi.spi.MessiUlidSequence;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The writer of one shard in one client, shared by its producers. The mechanics follow rawdata-client 3.x.
 * <p>
 * <b>Window.</b> Publishes append to the open window, a file under {@code local-temp-folder}. It is sealed when it is
 * {@code avro-file.max.seconds} old (a timer sees to that) or {@code avro-file.max.bytes} large, or when a producer
 * closes. A sealed window is uploaded in the background as the shard's next segment while publishes go on in a new
 * one. Uploads run one at a time in segment order; publishing waits while too many sealed windows wait.
 * <p>
 * <b>Whole calls.</b> An Avro block ends only between publish calls and is then written to the file, so a call that
 * returned survives a crash of the process, and a crash never keeps part of a call. The file is forced to disk every
 * {@code avro-file.sync.interval} bytes: a crash of the machine loses what was written since.
 * <p>
 * <b>One writer.</b> A segment number that is taken when a window opens or uploads means someone else wrote the shard.
 * The writer fails with {@link MessiWriterConflictException} and sets its windows aside as {@code .invalid}.
 * <p>
 * <b>Recovery.</b> A starting writer locks the shard's folder (one writer per folder) and uploads what a crash left,
 * as long as it follows the shard's end.
 */
final class AvroShardWriter {

    private static final Logger LOG = LoggerFactory.getLogger(AvroShardWriter.class);

    private static final String OPEN_SUFFIX = ".window.avro";
    private static final String SEALED_SUFFIX = ".sealed.avro";
    private static final String INVALID_SUFFIX = ".invalid";
    private static final String RESEAL_SUFFIX = ".reseal.tmp";
    private static final String LOCK_FILE = ".lock";
    private static final long CLOSED_BEFORE = Long.MIN_VALUE;

    /**
     * The folders this process holds. A second channel on a lock file must never be opened: closing it would release
     * the lock of the first (POSIX).
     */
    private static final Set<Path> HELD = ConcurrentHashMap.newKeySet();

    /**
     * Where the writer of a shard keeps its windows.
     */
    static Path folderOf(AvroSettings settings, String topic, String shardId) {
        return settings.localTempFolder().resolve(AvroLayout.topicFolder(topic)).resolve("shards").resolve(shardId);
    }

    /**
     * Whether an earlier writer left something in the shard's folder.
     */
    static boolean hasLeftovers(AvroSettings settings, String topic, String shardId) {
        Path folder = folderOf(settings, topic, shardId);
        if (!Files.isDirectory(folder)) {
            return false;
        }
        try (Stream<Path> files = Files.list(folder)) {
            return files.map(file -> file.getFileName().toString())
                    .anyMatch(name -> name.endsWith(OPEN_SUFFIX) || name.endsWith(SEALED_SUFFIX));
        } catch (IOException e) {
            throw new MessiException("Cannot read the buffer folder " + folder, e);
        }
    }

    private final AvroMessiClient client;
    private final AvroShardLog log;
    private final AvroStore store;
    private final AvroSettings settings;
    private final String topic;
    private final String shardId;
    private final Path folder;
    private final FileChannel lockChannel;
    private final FileLock folderLock;
    private final ReentrantLock appendLock = new ReentrantLock();

    // guarded by appendLock
    private AvroSegments.Tail tail; // the last segment this writer sealed or found
    private MessiUlidSequence ulids;
    private Window current;
    private boolean closed;

    // guarded by this
    private final Deque<Sealed> pending = new ArrayDeque<>();
    private boolean uploading;
    // while someone flushes, publishing does not hold back: the flush has its own time limit. Written under this
    private volatile int flushing;
    private RuntimeException failure;
    private boolean failureReported;
    private boolean leftBehind; // messages of a finished publish call are not in the store

    private static final class Window {
        final Path file;
        final long openedNanos = System.nanoTime();
        final FileOutputStream out;
        final DataFileWriter<GenericRecord> writer;
        final AvroSegments.Collector collector;
        long headerBytes;
        long blockStart; // where the next block starts
        long lastBlock; // where the last written block starts
        long forcedThrough;
        boolean torn; // a write failed in the middle of a call: only the written blocks may be kept
        ScheduledFuture<?> timer;

        Window(Path file, FileOutputStream out, DataFileWriter<GenericRecord> writer, AvroSegments.Collector collector) {
            this.file = file;
            this.out = out;
            this.writer = writer;
            this.collector = collector;
        }
    }

    private record Sealed(Path file, long segment) {
    }

    private AvroShardWriter(AvroMessiClient client, String topic, String shardId, Path folder,
                            FileChannel lockChannel, FileLock folderLock) {
        this.client = client;
        this.log = client.logOf(topic, shardId);
        this.store = client.store();
        this.settings = client.settings();
        this.topic = topic;
        this.shardId = shardId;
        this.folder = folder;
        this.lockChannel = lockChannel;
        this.folderLock = folderLock;
    }

    /**
     * Take the shard's folder and recover what a crash left in it.
     */
    static AvroShardWriter start(AvroMessiClient client, String topic, String shardId) {
        Path folder = folderOf(client.settings(), topic, shardId);
        Path held;
        try {
            Files.createDirectories(folder);
            held = folder.toRealPath();
        } catch (IOException e) {
            throw new MessiException("Cannot open the buffer folder " + folder + " of topic " + topic, e);
        }
        if (!HELD.add(held)) {
            throw inUse(folder, topic); // another client in this process
        }
        FileChannel channel;
        FileLock lock;
        try {
            channel = FileChannel.open(held.resolve(LOCK_FILE), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        } catch (IOException e) {
            HELD.remove(held);
            throw new MessiException("Cannot open the buffer folder " + folder + " of topic " + topic, e);
        }
        try {
            lock = channel.tryLock();
        } catch (OverlappingFileLockException e) {
            HELD.remove(held);
            throw inUse(folder, topic); // held by this process through another class loader: leave the channel open
        } catch (IOException e) {
            closeQuietly(channel);
            HELD.remove(held);
            throw new MessiException("Cannot lock the buffer folder " + folder, e);
        }
        if (lock == null) {
            closeQuietly(channel);
            HELD.remove(held);
            throw inUse(folder, topic);
        }
        AvroShardWriter writer = new AvroShardWriter(client, topic, shardId, held, channel, lock);
        try {
            writer.appendLock.lock();
            try {
                writer.recover();
            } finally {
                writer.appendLock.unlock();
            }
            return writer;
        } catch (IOException e) {
            writer.release();
            throw new MessiException("Cannot recover the buffer of topic " + topic + " in " + folder, e);
        } catch (RuntimeException e) {
            writer.release();
            throw e;
        }
    }

    private static MessiWriterConflictException inUse(Path folder, String topic) {
        return new MessiWriterConflictException("The buffer folder " + folder + " of topic " + topic
                + " is in use: only one client may write a shard");
    }

    String topic() {
        return topic;
    }

    String shardId() {
        return shardId;
    }

    synchronized boolean failed() {
        return failure != null;
    }

    // ---- publishing

    /**
     * Append the messages of one call to the open window. When this returns they are in the window's file.
     *
     * @return the messages as stored
     */
    List<MessiMessage> publish(MessiMessage[] messages) {
        letFlushesPass();
        appendLock.lock();
        try {
            if (closed) {
                throw new MessiClosedException("The writer of topic " + topic + " is closed");
            }
            throwIfFailed();
            for (MessiMessage message : messages) {
                ulids.validate(message); // refuse the whole call before anything of it is written
            }
            if (current != null && System.nanoTime() - current.openedNanos >= TimeUnit.SECONDS.toNanos(settings.maxSeconds())) {
                sealOrFail();
                throwIfFailed();
            }
            if (current == null) {
                openWindow();
            }
            Window window = current;
            List<MessiMessage> appended;
            try {
                appended = append(window, messages);
            } catch (IOException | RuntimeException e) {
                window.torn = true;
                throw report(fail(new MessiException("Writing the window of topic " + topic + " failed", e)));
            } catch (Error e) {
                window.torn = true;
                fail(new MessiException("Writing the window of topic " + topic + " failed", e));
                throw e;
            }
            if (window.blockStart >= settings.maxBytes()) {
                // the call is in the file: a failure from here on is reported by the next call
                sealOrFail();
            }
            return appended;
        } finally {
            appendLock.unlock();
        }
    }

    private List<MessiMessage> append(Window window, MessiMessage[] messages) throws IOException {
        long now = System.currentTimeMillis();
        List<MessiMessage> appended = new ArrayList<>(messages.length);
        for (MessiMessage message : messages) {
            MessiMessage stored = MessiMessages.stored(message, ulids.assign(message), client.technology(), shardId,
                    Long.toString(window.collector.nextSequence()), now);
            window.writer.append(AvroMessageSchema.toRecord(stored));
            window.collector.add(stored);
            appended.add(stored);
        }
        window.lastBlock = window.blockStart;
        window.blockStart = window.writer.sync(); // writes the block; the position is the file's length
        if (window.blockStart - window.forcedThrough >= settings.syncInterval()) {
            window.out.getFD().sync();
            window.forcedThrough = window.blockStart;
        }
        return appended;
    }

    private void openWindow() {
        long segment = tail.segment() + 1;
        boolean taken;
        try {
            taken = store.exists(log.key(segment));
        } catch (IOException e) {
            throw new MessiException("Cannot reach the store of topic " + topic, e); // nothing is lost: try again
        }
        if (taken) {
            throw report(fail(conflict()));
        }
        Path file = folder.resolve(AvroLayout.segmentName(segment) + OPEN_SUFFIX);
        FileOutputStream out = null;
        try {
            out = new FileOutputStream(file.toFile());
            DataFileWriter<GenericRecord> writer = AvroSegments.writer(store.location(), segment, tail, settings.codec());
            AvroSegments.create(writer, out, settings.syncInterval());
            Window window = new Window(file, out, writer, new AvroSegments.Collector(segment, tail));
            window.headerBytes = writer.sync();
            window.blockStart = window.headerBytes;
            out.getFD().sync(); // the header, so a crash from now on leaves a readable window
            window.forcedThrough = window.headerBytes;
            current = window;
            // the timer only hands over: a slow upload of one shard must not delay the timer of another
            window.timer = client.scheduler().schedule(() -> client.executor().execute(() -> sealIfStill(window)),
                    settings.maxSeconds(), TimeUnit.SECONDS);
        } catch (IOException | RuntimeException e) {
            if (out != null) {
                closeQuietly(out);
            }
            deleteQuietly(file);
            current = null;
            throw new MessiException("Cannot open a window of topic " + topic + " in " + folder, e);
        }
    }

    private void sealIfStill(Window window) {
        appendLock.lock();
        try {
            if (current == window && !window.torn && !failed()) {
                sealOrFail();
            }
        } finally {
            appendLock.unlock();
        }
    }

    /**
     * Seal the open window. A failure fails the writer and is reported to the next caller.
     */
    private void sealOrFail() {
        Window window = current;
        current = null;
        if (window.timer != null) {
            window.timer.cancel(false);
        }
        try {
            Path sealed = seal(window);
            if (sealed != null) {
                enqueue(new Sealed(sealed, window.collector.segment()));
            }
        } catch (IOException | RuntimeException e) {
            leaveBehind(window);
            fail(new MessiException("Sealing a window of topic " + topic + " failed", e));
        } catch (Error e) {
            leaveBehind(window);
            fail(new MessiException("Sealing a window of topic " + topic + " failed", e));
            throw e;
        }
    }

    /**
     * Close the window file, fill in its header and rename it.
     *
     * @return the sealed file, or null if the window was empty
     */
    private Path seal(Window window) throws IOException {
        window.writer.close();
        if (window.collector.count() == 0) {
            Files.deleteIfExists(window.file);
            return null;
        }
        AvroSegments.Summary summary = window.collector.summary(window.lastBlock);
        AvroSegments.fillSummary(window.file, summary, window.headerBytes);
        Path sealed = folder.resolve(AvroLayout.segmentName(summary.segment()) + SEALED_SUFFIX);
        Files.move(window.file, sealed, StandardCopyOption.ATOMIC_MOVE);
        tail = summary.asTail();
        return sealed;
    }

    private synchronized void enqueue(Sealed sealed) {
        boolean interrupted = false;
        while (pending.size() >= settings.maxPendingUploads() && failure == null && flushing == 0) {
            try {
                wait();
            } catch (InterruptedException e) {
                interrupted = true; // queued all the same: the window is on disk and must not be lost
                break;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        if (failure instanceof MessiWriterConflictException) {
            leftBehind = true;
            invalidate(sealed.file());
            return;
        }
        pending.addLast(sealed);
        if (failure == null && !uploading) {
            uploading = true;
            client.executor().execute(this::drain);
        }
    }

    // ---- uploading

    private void drain() {
        while (true) {
            Sealed next;
            synchronized (this) {
                if (pending.isEmpty() || failure != null) {
                    uploading = false;
                    notifyAll();
                    return;
                }
                next = pending.peekFirst();
            }
            try {
                if (!upload(next)) {
                    fail(conflict());
                    return;
                }
                if (failed()) {
                    return; // closed by a timeout meanwhile: the next writer finds the segment stored and drops the file
                }
                Files.delete(next.file());
            } catch (Throwable t) {
                fail(new MessiException("Uploading segment " + next.segment() + " of topic " + topic + " failed", t));
                return;
            }
            synchronized (this) {
                pending.pollFirst();
                notifyAll();
            }
            client.wake();
        }
    }

    private boolean upload(Sealed sealed) throws IOException, InterruptedException {
        byte[] content = Files.readAllBytes(sealed.file());
        long backoff = 200;
        for (int attempt = 1; ; attempt++) {
            try {
                return store.createIfAbsent(log.key(sealed.segment()), content);
            } catch (IOException | RuntimeException e) {
                if (attempt >= settings.uploadAttempts()) {
                    throw e;
                }
                LOG.warn("Attempt {} to upload segment {} of topic {} failed", attempt, sealed.segment(), topic, e);
                Thread.sleep(backoff);
                backoff = Math.min(backoff * 2, 5_000);
            }
        }
    }

    // ---- flush and close

    /**
     * Seal the open window and wait until it and the windows sealed before it are uploaded.
     *
     * @throws MessiException if the writer failed or the time ran out
     */
    void flush() {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(settings.closeTimeoutSeconds());
        long last = sealForFlush(false);
        if (last != CLOSED_BEFORE) {
            awaitUploads(end, last);
        }
        throwIfFailed();
    }

    /**
     * A flush switches back-pressure off while it waits for the append lock, and the lock is not fair. Publishers that
     * come meanwhile wait here, or they could keep overtaking the flush and let the backlog grow without bound.
     */
    private void letFlushesPass() {
        if (flushing == 0) {
            return;
        }
        boolean interrupted = false;
        synchronized (this) {
            while (flushing > 0) {
                try {
                    wait();
                } catch (InterruptedException e) {
                    interrupted = true; // as short a wait as the one for the lock, which cannot be interrupted
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * @param closing take no further appends
     * @return the last segment to wait for, or {@code CLOSED_BEFORE}
     */
    private long sealForFlush(boolean closing) {
        synchronized (this) {
            flushing++;
            notifyAll(); // a publisher waiting for room lets go of the append lock
        }
        try {
            appendLock.lock();
            try {
                if (closed) {
                    throwIfFailed();
                    return CLOSED_BEFORE;
                }
                closed = closing;
                if (!failed() && current != null && !current.torn) {
                    sealOrFail();
                }
                throwIfFailed();
                return tail.segment();
            } finally {
                appendLock.unlock();
            }
        } finally {
            synchronized (this) {
                flushing--;
                notifyAll();
            }
        }
    }

    private void awaitUploads(long end, long last) {
        synchronized (this) {
            while (!pending.isEmpty() && pending.peekFirst().segment() <= last && failure == null) {
                long left = end - System.nanoTime();
                if (left <= 0) {
                    throw new MessiException("Waiting for the uploads of topic " + topic + " timed out; the windows not"
                            + " uploaded stay in " + folder);
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(this, left);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new MessiException("Interrupted while waiting for the uploads of topic " + topic, e);
                }
            }
        }
    }

    /**
     * {@link #flush()} as a closing producer needs it: a failure its caller has already seen, with nothing left behind,
     * is not thrown again.
     */
    void flushForClose() {
        boolean reportedBefore;
        synchronized (this) {
            reportedBefore = failureReported;
        }
        try {
            flush();
        } catch (MessiException e) {
            if (!reportedBefore || hasUnuploaded()) {
                throw e;
            }
        }
    }

    private boolean hasUnuploaded() {
        appendLock.lock();
        try {
            synchronized (this) {
                return leftBehind || !pending.isEmpty() || (current != null && current.collector.count() > 0);
            }
        } finally {
            appendLock.unlock();
        }
    }

    /**
     * Upload what is buffered and release the folder. Publishing is refused from the start of the call.
     *
     * @throws MessiException if not everything was uploaded; what was not stays on disk
     */
    void close() {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(settings.closeTimeoutSeconds());
        boolean reportedBefore;
        synchronized (this) {
            reportedBefore = failureReported;
        }
        MessiException problem = null;
        try {
            long last = sealForFlush(true);
            if (last == CLOSED_BEFORE) {
                return;
            }
            awaitUploads(end, last);
            throwIfFailed();
        } catch (MessiException e) {
            if (!reportedBefore || hasUnuploaded()) {
                problem = e;
            }
            if (!failed()) {
                fail(e); // timed out or interrupted: no further upload starts
            }
        }
        appendLock.lock();
        try {
            closed = true;
            abandonOpenWindow();
            release();
        } finally {
            appendLock.unlock();
        }
        if (problem != null) {
            throw problem;
        }
    }

    private synchronized void leaveBehind(Window window) {
        leftBehind |= window.collector.count() > 0;
    }

    /**
     * The open window of a failed writer: set aside after a conflict, otherwise left for the next writer.
     */
    private void abandonOpenWindow() {
        Window window = current;
        current = null;
        if (window == null) {
            return;
        }
        if (window.timer != null) {
            window.timer.cancel(false);
        }
        leaveBehind(window);
        boolean conflict;
        synchronized (this) {
            conflict = failure instanceof MessiWriterConflictException;
        }
        if (window.torn) {
            closeQuietly(window.out); // drops Avro's unwritten block: only whole calls stay on disk
        } else {
            try {
                seal(window);
            } catch (IOException | RuntimeException e) {
                LOG.warn("Closing the window file {} failed", window.file, e);
            }
        }
        if (conflict) {
            Path sealed = folder.resolve(AvroLayout.segmentName(window.collector.segment()) + SEALED_SUFFIX);
            if (Files.exists(window.file)) {
                invalidate(window.file);
            }
            if (Files.exists(sealed)) {
                invalidate(sealed);
            }
        }
    }

    private void release() {
        try {
            if (folderLock.isValid()) {
                folderLock.release();
            }
        } catch (IOException e) {
            LOG.warn("Releasing the lock of {} failed", folder, e);
        }
        closeQuietly(lockChannel);
        HELD.remove(folder);
    }

    // ---- failure

    private MessiWriterConflictException conflict() {
        return new MessiWriterConflictException("Another writer wrote topic " + topic + " shard " + shardId);
    }

    /**
     * Note that a caller gets to see the failure, so that closing does not repeat it.
     */
    private synchronized RuntimeException report(RuntimeException cause) {
        failureReported = true;
        return cause;
    }

    private RuntimeException fail(RuntimeException cause) {
        boolean first;
        synchronized (this) {
            first = failure == null;
            if (first) {
                failure = cause;
                if (cause instanceof MessiWriterConflictException) {
                    leftBehind |= !pending.isEmpty();
                    pending.forEach(sealed -> invalidate(sealed.file()));
                    pending.clear();
                }
            }
            uploading = false;
            notifyAll();
        }
        if (first) {
            if (cause instanceof MessiWriterConflictException) {
                LOG.error("{}. This writer stops; windows not uploaded are kept as *{} in {}", cause.getMessage(), INVALID_SUFFIX, folder);
            } else {
                LOG.error("The writer of topic {} failed; windows not uploaded stay in {} and are uploaded when a writer"
                        + " starts again", topic, folder, cause);
            }
        }
        return cause;
    }

    private void throwIfFailed() {
        RuntimeException cause;
        synchronized (this) {
            cause = failure;
            if (cause != null) {
                failureReported = true;
            }
        }
        if (cause instanceof MessiWriterConflictException) {
            throw new MessiWriterConflictException(cause.getMessage(), cause);
        }
        if (cause != null) {
            throw new MessiException("The writer of topic " + topic + " failed: " + cause.getMessage(), cause);
        }
    }

    // ---- recovery

    private void recover() throws IOException {
        tail = log.tail();
        List<Path> files;
        try (Stream<Path> listing = Files.list(folder)) {
            files = listing.sorted().collect(Collectors.toList()); // names start with the segment number
        }
        boolean conflict = false;
        for (Path file : files) {
            String name = file.getFileName().toString();
            if (name.endsWith(RESEAL_SUFFIX)) {
                Files.delete(file); // cut short: the window it was made from is still there
            } else if (name.endsWith(OPEN_SUFFIX) || name.endsWith(SEALED_SUFFIX)) {
                if (conflict) {
                    invalidate(file);
                } else {
                    conflict = !recover(file, name.endsWith(SEALED_SUFFIX));
                }
            }
        }
        if (conflict) {
            throw new MessiWriterConflictException("Windows left by an earlier writer of topic " + topic + " do not follow"
                    + " the shard's end; they are kept as *" + INVALID_SUFFIX + " in " + folder);
        }
        ulids = new MessiUlidSequence(settings.futureToleranceMillis(), tail.lastUlid());
    }

    /**
     * Upload or remove one window left on disk.
     *
     * @return false if it does not follow the shard's end, and was set aside
     */
    private boolean recover(Path file, boolean sealed) throws IOException {
        AvroSegments.Leftover leftover = AvroSegments.readLeftover(file);
        if (sealed && (leftover == null || leftover.messages().size() < leftover.sealed())) {
            // it was whole on disk before it got its name: never upload a part of it, and never remove it
            throw new MessiException("The sealed window " + file + " is damaged and is kept; move it away to go on");
        }
        if (leftover == null || leftover.messages().isEmpty()) {
            Files.delete(file); // nothing was appended, or nothing of it reached the disk
            return true;
        }
        if (!leftover.store().equals(store.location())) {
            throw new MessiException("The window " + file + " was written for " + leftover.store() + ", not for "
                    + store.location() + ". Give each store its own local-temp-folder.");
        }
        boolean unchanged = sealed && leftover.sealed() == leftover.messages().size();
        byte[] content = unchanged ? Files.readAllBytes(file)
                : AvroSegments.encode(store.location(), leftover.segment(), leftover.previous(), leftover.messages(),
                settings.syncInterval(), settings.codec());
        boolean follows = leftover.segment() == tail.segment() + 1
                && leftover.previous().lastUlid().equals(tail.lastUlid())
                && leftover.previous().lastSequence() == tail.lastSequence();
        if (follows && !unchanged) {
            // Sealed before the upload: after a crash between the upload and the removal, the next start finds these
            // bytes in the store and only removes the file.
            file = reseal(file, leftover.segment(), content);
            sealed = true;
        }
        if (leftover.segment() <= tail.segment()) {
            byte[] stored = store.get(log.key(leftover.segment()));
            if (sealed && java.util.Arrays.equals(stored, content)) {
                Files.delete(file); // uploaded before the crash; only its removal was lost
                return true;
            }
        } else if (follows && store.createIfAbsent(log.key(leftover.segment()), content)) {
            LOG.info("Uploaded segment {} of topic {} left by an earlier writer ({} messages)", leftover.segment(), topic,
                    leftover.messages().size());
            Files.delete(file);
            tail = log.summary(leftover.segment()).asTail();
            client.wake();
            return true;
        }
        LOG.error("The window {} does not follow the end of topic {} (someone else wrote it); kept as *{}", file, topic,
                INVALID_SUFFIX);
        invalidate(file);
        return false;
    }

    /**
     * Replace a leftover with the given bytes, sealed and forced to disk, by atomic renames.
     */
    private Path reseal(Path file, long segment, byte[] content) throws IOException {
        Path temporary = folder.resolve(AvroLayout.segmentName(segment) + RESEAL_SUFFIX);
        try (FileOutputStream out = new FileOutputStream(temporary.toFile())) {
            out.write(content);
            out.getFD().sync();
        }
        Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE);
        Path sealed = folder.resolve(AvroLayout.segmentName(segment) + SEALED_SUFFIX);
        if (!sealed.equals(file)) {
            Files.move(file, sealed, StandardCopyOption.ATOMIC_MOVE);
        }
        return sealed;
    }

    private void invalidate(Path file) {
        try {
            Files.move(file, file.resolveSibling(file.getFileName() + "." + System.currentTimeMillis() + INVALID_SUFFIX),
                    StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            LOG.warn("Setting aside {} failed", file, e);
        }
    }

    private static void deleteQuietly(Path file) {
        try {
            Files.deleteIfExists(file);
        } catch (IOException e) {
            LOG.warn("Removing {} failed", file, e);
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        try {
            closeable.close();
        } catch (Exception e) {
            LOG.warn("Closing failed", e);
        }
    }
}
