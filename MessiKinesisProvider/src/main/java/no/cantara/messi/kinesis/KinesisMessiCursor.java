package no.cantara.messi.kinesis;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiCursor;
import no.cantara.messi.api.MessiCursorStartingPointType;
import no.cantara.messi.api.MessiNotCompatibleCursorException;

import java.time.Duration;
import java.time.Instant;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * A cursor of a shard of Messi on Kinesis. A cursor of messages, and the position of a consumer, hold a position in
 * each Kinesis shard that is being read; there is more than one where Kinesis shards have been split.
 * <p>
 * Checkpoint: {@code {"shard":"0","positions":{"shardId-000000000000":"after:495..."}}}. The cursor of a message also
 * holds when the message arrived: {@code "time":1790000000000}.
 */
public class KinesisMessiCursor implements MessiCursor {

    private static final ObjectMapper mapper = new ObjectMapper();

    final String shardId;
    final MessiCursorStartingPointType type;
    final Instant timestamp;
    final String sequenceNumber;
    final ULID.Value ulid;
    final String externalId;
    final Instant externalIdTimestamp;
    final Duration externalIdTimestampTolerance;
    final boolean inclusive;
    /**
     * Set for the cursor of a checkpoint, and then the other fields apart from the shard are not used.
     */
    final Map<String, KinesisPosition> positions;
    /**
     * When the positions come from one message rather than from a consumer: the time it arrived. Else 0.
     */
    final long messageTime;

    private KinesisMessiCursor(Builder builder) {
        this.shardId = builder.shardId;
        this.type = builder.type;
        this.timestamp = builder.timestamp;
        this.sequenceNumber = builder.sequenceNumber;
        this.ulid = builder.ulid;
        this.externalId = builder.externalId;
        this.externalIdTimestamp = builder.externalIdTimestamp;
        this.externalIdTimestampTolerance = builder.externalIdTimestampTolerance;
        this.inclusive = builder.inclusive;
        this.positions = builder.positions;
        this.messageTime = builder.messageTime;
    }

    KinesisMessiCursor(String shardId, Map<String, KinesisPosition> positions) {
        this(shardId, positions, 0);
    }

    private KinesisMessiCursor(String shardId, Map<String, KinesisPosition> positions, long messageTime) {
        this.shardId = shardId;
        this.type = MessiCursorStartingPointType.AT_PROVIDER_SEQUENCE;
        this.timestamp = null;
        this.sequenceNumber = null;
        this.ulid = null;
        this.externalId = null;
        this.externalIdTimestamp = null;
        this.externalIdTimestampTolerance = null;
        this.inclusive = false;
        this.positions = new TreeMap<>(positions);
        this.messageTime = messageTime;
    }

    /**
     * A cursor at one message: the Kinesis shard it is in, its sequence number and when it arrived.
     */
    static KinesisMessiCursor ofMessage(String shardId, String kinesisShardId, String sequenceNumber, boolean inclusive,
                                        long arrival) {
        return new KinesisMessiCursor(shardId, Map.of(kinesisShardId, KinesisPosition.at(sequenceNumber, inclusive)),
                Math.max(1, arrival));
    }

    @Override
    public String checkpoint() {
        ObjectNode node = mapper.createObjectNode();
        node.put("shard", shardId);
        if (positions == null) {
            if (type != MessiCursorStartingPointType.AT_PROVIDER_SEQUENCE) {
                throw new IllegalStateException("Only cursors of messages and positions of consumers can be checkpointed");
            }
            node.put("sequence", sequenceNumber);
            node.put("inclusive", inclusive);
            return node.toString();
        }
        if (messageTime > 0) {
            node.put("time", messageTime);
        }
        ObjectNode encoded = node.putObject("positions");
        positions.forEach((shard, position) -> encoded.put(shard, position.encode()));
        return node.toString();
    }

    /**
     * The one sequence number a cursor stands for.
     *
     * @param kinesisShardId null when the cursor was made from the number alone
     */
    private record Single(String kinesisShardId, KinesisPosition position) {
    }

    private Single single() {
        if (positions == null && type == MessiCursorStartingPointType.AT_PROVIDER_SEQUENCE) {
            KinesisSequenceNumber at = KinesisSequenceNumber.parse(sequenceNumber);
            return new Single(at.kinesisShardId(), KinesisPosition.at(at.number(), inclusive));
        }
        if (positions == null || positions.size() != 1 || !positions.values().iterator().next().hasSequenceNumber()) {
            throw new MessiNotCompatibleCursorException("Only cursors at one sequence number can be compared: " + this);
        }
        Map.Entry<String, KinesisPosition> only = positions.entrySet().iterator().next();
        return new Single(only.getKey(), only.getValue());
    }

    @Override
    public int compareTo(MessiCursor other) throws NullPointerException, MessiNotCompatibleCursorException {
        Objects.requireNonNull(other);
        if (!(other instanceof KinesisMessiCursor o)) {
            throw new MessiNotCompatibleCursorException("Not a cursor of the Kinesis provider: " + other);
        }
        Single mine = single();
        Single theirs = o.single();
        if (!Objects.equals(shardId, o.shardId) || mine.kinesisShardId() != null && theirs.kinesisShardId() != null
                && !mine.kinesisShardId().equals(theirs.kinesisShardId())) {
            throw new MessiNotCompatibleCursorException("Cursors of different shards cannot be compared");
        }
        int comparison = mine.position().numericSequenceNumber().compareTo(theirs.position().numericSequenceNumber());
        if (comparison != 0) {
            return comparison;
        }
        // at a message is before after it
        return mine.position().type().compareTo(theirs.position().type());
    }

    @Override
    public String toString() {
        return "KinesisMessiCursor{shardId=" + shardId + ", type=" + type + ", positions=" + positions + '}';
    }

    static class Builder implements MessiCursor.Builder {
        String shardId;
        MessiCursorStartingPointType type;
        Instant timestamp;
        String sequenceNumber;
        ULID.Value ulid;
        String externalId;
        Instant externalIdTimestamp;
        Duration externalIdTimestampTolerance;
        boolean inclusive = false;
        Map<String, KinesisPosition> positions;
        long messageTime;

        @Override
        public Builder shardId(String shardId) {
            this.shardId = shardId;
            return this;
        }

        @Override
        public Builder now() {
            this.type = MessiCursorStartingPointType.NOW;
            return this;
        }

        @Override
        public Builder oldest() {
            this.type = MessiCursorStartingPointType.OLDEST_RETAINED;
            return this;
        }

        @Override
        public Builder providerTimestamp(Instant timestamp) {
            this.type = MessiCursorStartingPointType.AT_PROVIDER_TIME;
            this.timestamp = Objects.requireNonNull(timestamp);
            return this;
        }

        @Override
        public Builder providerSequenceNumber(String sequenceNumber) {
            this.type = MessiCursorStartingPointType.AT_PROVIDER_SEQUENCE;
            this.sequenceNumber = Objects.requireNonNull(sequenceNumber);
            return this;
        }

        @Override
        public Builder ulid(ULID.Value ulid) {
            this.type = MessiCursorStartingPointType.AT_ULID;
            this.ulid = Objects.requireNonNull(ulid);
            return this;
        }

        @Override
        public Builder externalId(String externalId, Instant externalIdTimestamp, Duration externalIdTimestampTolerance) {
            this.type = MessiCursorStartingPointType.AT_EXTERNAL_ID;
            this.externalId = Objects.requireNonNull(externalId);
            this.externalIdTimestamp = Objects.requireNonNull(externalIdTimestamp);
            this.externalIdTimestampTolerance = Objects.requireNonNull(externalIdTimestampTolerance);
            return this;
        }

        @Override
        public Builder inclusive(boolean inclusive) {
            this.inclusive = inclusive;
            return this;
        }

        @Override
        public Builder checkpoint(String checkpoint) {
            Objects.requireNonNull(checkpoint);
            try {
                JsonNode node = mapper.readTree(checkpoint);
                JsonNode shard = node.get("shard");
                JsonNode encoded = node.get("positions");
                JsonNode sequence = node.get("sequence");
                if (shard == null || !shard.isTextual()) {
                    throw new IllegalArgumentException("checkpoint is not valid: " + checkpoint);
                }
                this.shardId = shard.asText();
                this.type = MessiCursorStartingPointType.AT_PROVIDER_SEQUENCE;
                if (encoded == null && sequence != null && sequence.isTextual()) {
                    this.sequenceNumber = sequence.asText();
                    this.inclusive = node.path("inclusive").asBoolean(false);
                    return this;
                }
                if (encoded == null || !encoded.isObject() || encoded.isEmpty()) {
                    throw new IllegalArgumentException("checkpoint is not valid: " + checkpoint);
                }
                Map<String, KinesisPosition> decoded = new LinkedHashMap<>();
                for (Iterator<Map.Entry<String, JsonNode>> fields = encoded.fields(); fields.hasNext(); ) {
                    Map.Entry<String, JsonNode> field = fields.next();
                    decoded.put(field.getKey(), KinesisPosition.decode(field.getValue().asText()));
                }
                this.positions = new TreeMap<>(decoded);
                this.messageTime = node.path("time").asLong(0);
                return this;
            } catch (JsonProcessingException | NumberFormatException e) {
                throw new IllegalArgumentException("checkpoint is not valid: " + checkpoint, e);
            }
        }

        @Override
        public KinesisMessiCursor build() {
            Objects.requireNonNull(type, "the cursor has no starting point");
            return new KinesisMessiCursor(this);
        }
    }
}
