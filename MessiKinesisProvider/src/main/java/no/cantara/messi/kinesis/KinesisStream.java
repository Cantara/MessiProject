package no.cantara.messi.kinesis;

import software.amazon.awssdk.services.kinesis.model.Tag;
import software.amazon.awssdk.services.kinesis.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.kinesis.model.LimitExceededException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.AbortedException;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import java.util.function.Supplier;
import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.spi.MessiUlidSequence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.model.DescribeStreamSummaryRequest;
import software.amazon.awssdk.services.kinesis.model.ListShardsRequest;
import software.amazon.awssdk.services.kinesis.model.ListShardsResponse;
import software.amazon.awssdk.services.kinesis.model.ResourceInUseException;
import software.amazon.awssdk.services.kinesis.model.ResourceNotFoundException;
import software.amazon.awssdk.services.kinesis.model.Shard;
import software.amazon.awssdk.services.kinesis.model.StreamStatus;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;

/**
 * The stream of one topic, and how many Messi shards it has. The number is kept with the stream, in the tag
 * {@value #SHARDS_TAG}, so that every client agrees on it; a stream without the tag has one.
 */
final class KinesisStream {

    private static final Logger log = LoggerFactory.getLogger(KinesisStream.class);

    static final String SHARDS_TAG = "messi.shards";

    private static final Pattern STREAM_NAME = Pattern.compile("[A-Za-z0-9_.-]{1,128}");
    private static final int ATTEMPTS = 6;
    private static final long FIRST_PAUSE_MILLIS = 100;

    private final KinesisClient kinesis;
    private final KinesisMessiSettings settings;
    final String name;
    final MessiUlidSequence ulids;
    final ReentrantLock publishLock = new ReentrantLock(); // so that the order of ULIDs is the order of the stream
    private volatile boolean ready;
    private int shardCount; // set before ready

    KinesisStream(KinesisClient kinesis, KinesisMessiSettings settings, String topic) {
        this.kinesis = kinesis;
        this.settings = settings;
        this.name = settings.streamPrefix() + topic;
        this.ulids = new MessiUlidSequence(settings.futureToleranceMillis(), MessiULIDUtils.beginningOfTime());
        if (!STREAM_NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("Not a Kinesis stream name (at most 128 letters, digits, '_', '.' and '-'): " + name);
        }
    }

    /**
     * Wait until the stream is there and active, creating it if configured to.
     */
    synchronized void ready() {
        if (ready) {
            return;
        }
        try {
            boolean created = false;
            if (status() == null) {
                if (!settings.autocreate()) {
                    throw new MessiException("There is no Kinesis stream " + name);
                }
                log.info("Creating the Kinesis stream {}", name);
                try {
                    kinesis.createStream(request -> request.streamName(name).shardCount(settings.shardCount())
                            .tags(Map.of(SHARDS_TAG, Integer.toString(settings.shardCount()))));
                    created = true;
                } catch (ResourceInUseException e) {
                    log.debug("Someone else created the stream {}", name);
                }
            }
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(5);
            StreamStatus status;
            while ((status = status()) != StreamStatus.ACTIVE && status != StreamStatus.UPDATING) {
                if (deadline - System.nanoTime() < 0) {
                    throw new MessiException("The Kinesis stream " + name + " did not become active: " + status);
                }
                Thread.sleep(200);
            }
            if (created) { // again, for services that do not take tags when a stream is created
                kinesis.addTagsToStream(request -> request.streamName(name)
                        .tags(Map.of(SHARDS_TAG, Integer.toString(settings.shardCount()))));
            }
            shardCount = storedShardCount();
            ready = true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MessiException("Interrupted while waiting for the stream " + name, e);
        } catch (SdkException e) {
            throw new MessiException("No access to the Kinesis stream " + name + ": " + e.getMessage(), e);
        }
    }

    private StreamStatus status() {
        try {
            return kinesis.describeStreamSummary(DescribeStreamSummaryRequest.builder().streamName(name).build())
                    .streamDescriptionSummary().streamStatus();
        } catch (ResourceNotFoundException e) {
            return null;
        }
    }

    private int storedShardCount() {
        String tagged = kinesis.listTagsForStream(request -> request.streamName(name).limit(50)).tags().stream()
                .filter(tag -> SHARDS_TAG.equals(tag.key()))
                .map(Tag::value)
                .findFirst()
                .orElse("1");
        if (!tagged.matches("[1-9][0-9]{0,3}")) {
            throw new MessiException("The tag " + SHARDS_TAG + " of the stream " + name + " is not a number of shards: " + tagged);
        }
        return Integer.parseInt(tagged);
    }

    /**
     * How many Messi shards the topic has.
     */
    synchronized int shardCount() {
        ready();
        return shardCount;
    }

    /**
     * The Messi shard with the id, or null if the topic has none with it.
     */
    KinesisSlice sliceOf(String shardId) {
        int count = shardCount();
        if (!shardId.matches("0|[1-9][0-9]{0,3}") || Integer.parseInt(shardId) >= count) {
            return null;
        }
        return new KinesisSlice(Integer.parseInt(shardId), count);
    }

    /**
     * Make a request, again after a pause if Kinesis is busy or cannot be reached.
     */
    static <T> T retrying(Supplier<T> request) throws InterruptedException {
        for (int attempt = 1; ; attempt++) {
            try {
                return request.get();
            } catch (AbortedException e) {
                Thread.interrupted();
                throw new InterruptedException("Interrupted while asking Kinesis");
            } catch (SdkException e) {
                if (attempt >= ATTEMPTS || !isPassing(e)) {
                    throw e;
                }
                log.debug("Asking Kinesis again: {}", e.getMessage());
                Thread.sleep(FIRST_PAUSE_MILLIS << (attempt - 1));
            }
        }
    }

    private static boolean isPassing(SdkException e) {
        if (e instanceof AwsServiceException service) {
            return service.isThrottlingException() || service.statusCode() >= 500
                    || e instanceof LimitExceededException || e instanceof ProvisionedThroughputExceededException;
        }
        return e instanceof SdkClientException; // the network
    }

    /**
     * Every retained shard of the stream, open and closed, by id.
     */
    Map<String, Shard> allShards() {
        try {
            return allShardsInterruptibly();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MessiException("Interrupted while listing the shards of " + name, e);
        }
    }

    Map<String, Shard> allShardsInterruptibly() throws InterruptedException {
        ready();
        Map<String, Shard> shards = new LinkedHashMap<>();
        String nextToken = null;
        try {
            do {
                ListShardsRequest.Builder request = ListShardsRequest.builder();
                if (nextToken == null) {
                    request.streamName(name);
                } else {
                    request.nextToken(nextToken);
                }
                ListShardsRequest page = request.build();
                ListShardsResponse response = retrying(() -> kinesis.listShards(page));
                response.shards().forEach(shard -> shards.put(shard.shardId(), shard));
                nextToken = response.nextToken();
            } while (nextToken != null);
        } catch (SdkException e) {
            throw new MessiException("Listing the shards of " + name + " failed: " + e.getMessage(), e);
        }
        return shards;
    }

}
