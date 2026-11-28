package no.cantara.messi.kinesis;

import com.google.protobuf.InvalidProtocolBufferException;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiNotCompatibleCursorException;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.AbortedException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.model.ChildShard;
import software.amazon.awssdk.services.kinesis.model.ExpiredIteratorException;
import software.amazon.awssdk.services.kinesis.model.GetRecordsRequest;
import software.amazon.awssdk.services.kinesis.model.GetRecordsResponse;
import software.amazon.awssdk.services.kinesis.model.GetShardIteratorRequest;
import software.amazon.awssdk.services.kinesis.model.InvalidArgumentException;
import software.amazon.awssdk.services.kinesis.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.kinesis.model.Record;
import software.amazon.awssdk.services.kinesis.model.Shard;
import software.amazon.awssdk.services.kinesis.model.ShardIteratorType;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Reads the Kinesis shards of one lineage, when asked to. It keeps two positions: how far it has fetched, to continue
 * from, and how far records have been taken from it, which is what a checkpoint holds. Not thread-safe.
 * <p>
 * A record that is not a Messi message is skipped, logged and counted.
 */
final class KinesisReader {

    private static final Logger log = LoggerFactory.getLogger(KinesisReader.class);

    static final String TECHNOLOGY = "kinesis";
    private static final int RECORDS_PER_REQUEST = 1_000;
    private static final long BUSY_PAUSE_NANOS = TimeUnit.MILLISECONDS.toNanos(200); // Kinesis allows 5 reads a second
    private static final long MAX_BACKOFF_NANOS = TimeUnit.SECONDS.toNanos(5);

    /**
     * A record that was fetched and not yet taken.
     */
    record Fetched(MessiMessage message, String shardId, String sequenceNumber, long arrival) {
    }

    private static final class ShardReader {
        final String shardId;
        KinesisPosition resume; // where a new iterator starts
        final long notBefore; // records that arrived earlier are skipped; inherited by the children
        String iterator;
        long nextRequest = System.nanoTime();
        int failures;
        boolean caughtUp;

        private ShardReader(String shardId, KinesisPosition resume, long notBefore) {
            this.shardId = shardId;
            this.resume = resume;
            this.notBefore = notBefore;
        }
    }

    /**
     * The end of a shard, in line with the records so that the positions change when the records before it are taken.
     */
    private record EndOfShard(String shardId, List<String> children, long notBefore) {
    }

    private final KinesisClient kinesis;
    private final KinesisStream stream;
    private final long pollIntervalNanos;
    private final AtomicLong skipped;
    private final List<ShardReader> readers = new ArrayList<>();
    private final ArrayDeque<Object> buffer = new ArrayDeque<>();
    private final Map<String, KinesisPosition> taken = new TreeMap<>();
    private int turn;

    /**
     * @param start     the position in each shard to read
     * @param notBefore skip records that arrived before this time, or 0
     */
    KinesisReader(KinesisClient kinesis, KinesisStream stream, long pollIntervalMillis, AtomicLong skipped,
                  Map<String, KinesisPosition> start, long notBefore) throws InterruptedException {
        this.kinesis = kinesis;
        this.stream = stream;
        this.pollIntervalNanos = TimeUnit.MILLISECONDS.toNanos(pollIntervalMillis);
        this.skipped = skipped;
        Map<String, Shard> shards = stream.allShards();
        long now = System.currentTimeMillis();
        for (Map.Entry<String, KinesisPosition> entry : start.entrySet()) {
            String shardId = entry.getKey();
            KinesisPosition position = entry.getValue();
            if (!shards.containsKey(shardId)) {
                List<String> children = KinesisStream.childrenOf(shards, shardId);
                if (children.isEmpty()) {
                    throw new MessiNotCompatibleCursorException("The stream " + stream.name + " has no shard " + shardId);
                }
                log.warn("Shard {} of {} has expired; continuing with the shards that followed it", shardId, stream.name);
                children.forEach(child -> add(child, KinesisPosition.OLDEST, notBefore, now));
                continue;
            }
            add(shardId, position, Math.max(notBefore, position.type() == KinesisPosition.Type.TIME ? position.timestamp() : 0), now);
        }
        for (ShardReader reader : readers) {
            if (reader.resume.type() == KinesisPosition.Type.LATEST) {
                reader.iterator = iterator(reader); // fixes "latest" now, not at the first receive
                reader.resume = KinesisPosition.time(now);
            } else if (reader.resume.hasSequenceNumber()) {
                try {
                    reader.iterator = iterator(reader);
                } catch (InvalidArgumentException e) {
                    throw new MessiNotCompatibleCursorException(
                            "Not a sequence number of shard " + reader.shardId + ": " + reader.resume.sequenceNumber(), e);
                }
            }
        }
    }

    private void add(String shardId, KinesisPosition position, long notBefore, long now) {
        readers.add(new ShardReader(shardId, position, notBefore));
        taken.put(shardId, position.type() == KinesisPosition.Type.LATEST ? KinesisPosition.time(now) : position);
    }

    /**
     * @return the next fetched record, or null if there is none
     */
    Fetched take() {
        Object next;
        while ((next = buffer.poll()) != null) {
            if (next instanceof Fetched fetched) {
                taken.put(fetched.shardId(), KinesisPosition.at(fetched.sequenceNumber(), false));
                return fetched;
            }
            EndOfShard end = (EndOfShard) next;
            taken.remove(end.shardId());
            end.children().forEach(child -> taken.put(child,
                    end.notBefore() > 0 ? KinesisPosition.time(end.notBefore()) : KinesisPosition.OLDEST));
        }
        return null;
    }

    /**
     * Put back the record that was just taken.
     */
    void untake(Fetched fetched) {
        buffer.addFirst(fetched);
        taken.put(fetched.shardId(), KinesisPosition.at(fetched.sequenceNumber(), true));
    }

    Map<String, KinesisPosition> positions() {
        return new LinkedHashMap<>(taken);
    }

    /**
     * Everything there was has been fetched and taken.
     */
    boolean isCaughtUp() {
        return buffer.isEmpty() && readers.stream().allMatch(reader -> reader.caughtUp);
    }

    long nanosUntilNextRequest() {
        long now = System.nanoTime();
        return readers.stream().mapToLong(reader -> reader.nextRequest - now).min().orElse(pollIntervalNanos);
    }

    /**
     * Ask Kinesis once, for one shard that is due.
     *
     * @return false if no shard was due
     */
    boolean fetch() throws InterruptedException {
        long now = System.nanoTime();
        for (int i = 0; i < readers.size(); i++) {
            ShardReader reader = readers.get(Math.floorMod(turn + i, readers.size()));
            if (reader.nextRequest - now <= 0) {
                turn = Math.floorMod(turn + i + 1, readers.size());
                fetch(reader);
                return true;
            }
        }
        return false;
    }

    private void fetch(ShardReader reader) throws InterruptedException {
        try {
            if (reader.iterator == null) {
                reader.iterator = iterator(reader);
            }
            GetRecordsResponse response = kinesis.getRecords(GetRecordsRequest.builder()
                    .shardIterator(reader.iterator)
                    .limit(RECORDS_PER_REQUEST)
                    .build());
            reader.failures = 0;
            for (Record record : response.records()) {
                receive(reader, record);
            }
            String next = response.nextShardIterator();
            long behind = response.millisBehindLatest() == null ? 0 : response.millisBehindLatest();
            reader.caughtUp = response.records().isEmpty() && behind == 0;
            reader.nextRequest = System.nanoTime() + (reader.caughtUp ? pollIntervalNanos : BUSY_PAUSE_NANOS);
            boolean ended = next == null || (response.hasChildShards() && !response.childShards().isEmpty());
            // after the end, an iterator would be made again from the last record fetched, should end() fail
            reader.iterator = ended ? null : next;
            if (ended) {
                end(reader, response.childShards().stream().map(ChildShard::shardId).toList());
            }
        } catch (ExpiredIteratorException e) {
            log.debug("The iterator of shard {} of {} expired", reader.shardId, stream.name);
            reader.iterator = null; // a new one continues after the last record fetched
        } catch (ProvisionedThroughputExceededException e) {
            backOff(reader, e);
        } catch (AbortedException e) {
            Thread.interrupted();
            throw new InterruptedException("Interrupted while reading " + stream.name);
        } catch (SdkException e) {
            if (e instanceof AwsServiceException service && !service.isThrottlingException() && service.statusCode() < 500) {
                throw new MessiException("Reading shard " + reader.shardId + " of " + stream.name + " failed: " + e.getMessage(), e);
            }
            if (!(e instanceof AwsServiceException || e instanceof SdkClientException)) {
                throw new MessiException("Reading " + stream.name + " failed: " + e.getMessage(), e);
            }
            backOff(reader, e);
        }
    }

    private void backOff(ShardReader reader, Exception cause) {
        long pause = Math.min(MAX_BACKOFF_NANOS, BUSY_PAUSE_NANOS << Math.min(reader.failures++, 10));
        reader.nextRequest = System.nanoTime() + pause;
        log.warn("Reading shard {} of {} again in {} ms: {}", reader.shardId, stream.name,
                TimeUnit.NANOSECONDS.toMillis(pause), cause.getMessage());
    }

    private void receive(ShardReader reader, Record record) {
        long arrival = record.approximateArrivalTimestamp().toEpochMilli();
        reader.resume = KinesisPosition.at(record.sequenceNumber(), false);
        if (arrival < reader.notBefore) {
            return;
        }
        try {
            MessiMessage message = MessiMessage.parseFrom(record.data().asByteArrayUnsafe());
            if (!message.hasUlid()) {
                throw new InvalidProtocolBufferException("The message has no ULID");
            }
            buffer.add(new Fetched(MessiMessages.stored(message, MessiULIDUtils.toUlid(message.getUlid()), TECHNOLOGY,
                    reader.shardId, record.sequenceNumber(), arrival), reader.shardId, record.sequenceNumber(), arrival));
        } catch (InvalidProtocolBufferException e) {
            skipped.incrementAndGet();
            log.warn("Skipping record {} of shard {} of {}, which is not a Messi message: {}",
                    record.sequenceNumber(), reader.shardId, stream.name, e.getMessage());
        }
    }

    private void end(ShardReader reader, List<String> announced) {
        Map<String, Shard> shards = stream.allShards();
        if (!shards.keySet().containsAll(announced)) {
            backOff(reader, new MessiException("The shards after " + reader.shardId + " are not listed yet"));
            return;
        }
        List<String> children = KinesisStream.childrenOf(shards, reader.shardId);
        readers.remove(reader);
        for (String child : children) {
            readers.add(new ShardReader(child, KinesisPosition.OLDEST, reader.notBefore));
        }
        buffer.add(new EndOfShard(reader.shardId, children, reader.notBefore));
        log.info("Shard {} of {} has been read to its end; continuing with {}", reader.shardId, stream.name, children);
    }

    private String iterator(ShardReader reader) {
        GetShardIteratorRequest.Builder request = GetShardIteratorRequest.builder()
                .streamName(stream.name)
                .shardId(reader.shardId);
        KinesisPosition position = reader.resume;
        switch (position.type()) {
            case OLDEST -> request.shardIteratorType(ShardIteratorType.TRIM_HORIZON);
            case LATEST -> request.shardIteratorType(ShardIteratorType.LATEST);
            case TIME -> {
                if (position.timestamp() <= 0) {
                    request.shardIteratorType(ShardIteratorType.TRIM_HORIZON);
                } else if (position.timestamp() > System.currentTimeMillis()) {
                    request.shardIteratorType(ShardIteratorType.LATEST); // notBefore filters what comes too early
                } else {
                    request.shardIteratorType(ShardIteratorType.AT_TIMESTAMP)
                            .timestamp(Instant.ofEpochMilli(position.timestamp()));
                }
            }
            case AT -> request.shardIteratorType(ShardIteratorType.AT_SEQUENCE_NUMBER)
                    .startingSequenceNumber(position.sequenceNumber());
            case AFTER -> request.shardIteratorType(ShardIteratorType.AFTER_SEQUENCE_NUMBER)
                    .startingSequenceNumber(position.sequenceNumber());
        }
        return kinesis.getShardIterator(request.build()).shardIterator();
    }
}
