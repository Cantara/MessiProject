package no.cantara.messi.kinesis;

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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;

/**
 * The stream of one topic.
 * <p>
 * Kinesis shards come and go when a stream is resharded. A shard of Messi is a lineage: it is named after the oldest
 * shard that is still retained, and takes in the shards that this one was split into, and so on. After a merge the new
 * shard belongs to the lineage of its first parent only.
 */
final class KinesisStream {

    private static final Logger log = LoggerFactory.getLogger(KinesisStream.class);

    private static final Pattern STREAM_NAME = Pattern.compile("[A-Za-z0-9_.-]{1,128}");
    private static final Pattern SHARD_ID = Pattern.compile("shardId-(\\d{12})");

    private final KinesisClient kinesis;
    private final KinesisMessiSettings settings;
    final String name;
    final MessiUlidSequence ulids;
    final ReentrantLock publishLock = new ReentrantLock(); // so that the order of ULIDs is the order of the stream
    private volatile boolean ready;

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
            if (status() == null) {
                if (!settings.autocreate()) {
                    throw new MessiException("There is no Kinesis stream " + name);
                }
                log.info("Creating the Kinesis stream {}", name);
                try {
                    kinesis.createStream(request -> request.streamName(name).shardCount(settings.shardCount()));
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

    /**
     * Every retained shard of the stream, open and closed, by id.
     */
    Map<String, Shard> allShards() {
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
                ListShardsResponse response = kinesis.listShards(request.build());
                response.shards().forEach(shard -> shards.put(shard.shardId(), shard));
                nextToken = response.nextToken();
            } while (nextToken != null);
        } catch (SdkException e) {
            throw new MessiException("Listing the shards of " + name + " failed: " + e.getMessage(), e);
        }
        return shards;
    }

    /**
     * The shards of Messi: those whose parent is no longer retained, or never was.
     */
    List<String> lineages() {
        Map<String, Shard> shards = allShards();
        return shards.values().stream()
                .filter(shard -> shard.parentShardId() == null || !shards.containsKey(shard.parentShardId()))
                .map(Shard::shardId)
                .sorted()
                .toList();
    }

    /**
     * A lineage stays usable after the shard it is named after has expired.
     */
    boolean hasExisted(String shardId) {
        java.util.regex.Matcher matcher = SHARD_ID.matcher(shardId);
        if (!matcher.matches()) {
            return false;
        }
        long index = Long.parseLong(matcher.group(1));
        return allShards().keySet().stream()
                .map(SHARD_ID::matcher)
                .anyMatch(other -> other.matches() && Long.parseLong(other.group(1)) >= index);
    }

    /**
     * The shards that carry on after the given one, in its lineage.
     */
    static List<String> childrenOf(Map<String, Shard> shards, String shardId) {
        List<String> children = new ArrayList<>();
        shards.values().forEach(shard -> {
            if (shardId.equals(shard.parentShardId())) {
                children.add(shard.shardId());
            }
        });
        return children;
    }

    static boolean isOpen(Shard shard) {
        return shard.sequenceNumberRange().endingSequenceNumber() == null;
    }
}
