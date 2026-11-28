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
 * A cursor of a Kinesis shard of Messi. A cursor of messages, and the position of a consumer, hold a position in each
 * Kinesis shard that is being read; there is more than one after a split.
 * <p>
 * Checkpoint: {@code {"shard":"shardId-000000000000","positions":{"shardId-000000000000":"after:495..."}}}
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
     * The positions come from one message, not from a consumer.
     */
    final boolean ofMessage;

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
        this.ofMessage = builder.ofMessage;
    }

    KinesisMessiCursor(String shardId, Map<String, KinesisPosition> positions) {
        this(shardId, positions, false);
    }

    private KinesisMessiCursor(String shardId, Map<String, KinesisPosition> positions, boolean ofMessage) {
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
        this.ofMessage = ofMessage;
    }

    /**
     * A cursor at one message: the Kinesis shard it is in, and its sequence number.
     */
    static KinesisMessiCursor ofMessage(String lineage, String kinesisShardId, String sequenceNumber, boolean inclusive) {
        return new KinesisMessiCursor(lineage, Map.of(kinesisShardId, KinesisPosition.at(sequenceNumber, inclusive)), true);
    }

    @Override
    public String checkpoint() {
        Map<String, KinesisPosition> stored = positions;
        if (stored == null && type == MessiCursorStartingPointType.AT_PROVIDER_SEQUENCE) {
            stored = Map.of(shardId, KinesisPosition.at(sequenceNumber, inclusive));
        }
        if (stored == null) {
            throw new IllegalStateException("Only cursors of messages and positions of consumers can be checkpointed");
        }
        ObjectNode node = mapper.createObjectNode();
        node.put("shard", shardId);
        if (ofMessage) {
            node.put("message", true);
        }
        ObjectNode encoded = node.putObject("positions");
        stored.forEach((shard, position) -> encoded.put(shard, position.encode()));
        return node.toString();
    }

    /**
     * The one sequence number the cursor stands for, if it does.
     */
    private Map.Entry<String, KinesisPosition> single() {
        Map<String, KinesisPosition> at = positions;
        if (at == null && type == MessiCursorStartingPointType.AT_PROVIDER_SEQUENCE) {
            at = Map.of(shardId, KinesisPosition.at(sequenceNumber, inclusive));
        }
        if (at == null || at.size() != 1 || !at.values().iterator().next().hasSequenceNumber()) {
            throw new MessiNotCompatibleCursorException("Only cursors at one sequence number can be compared: " + this);
        }
        return at.entrySet().iterator().next();
    }

    @Override
    public int compareTo(MessiCursor other) throws NullPointerException, MessiNotCompatibleCursorException {
        Objects.requireNonNull(other);
        if (!(other instanceof KinesisMessiCursor o)) {
            throw new MessiNotCompatibleCursorException("Not a cursor of the Kinesis provider: " + other);
        }
        Map.Entry<String, KinesisPosition> mine = single();
        Map.Entry<String, KinesisPosition> theirs = o.single();
        if (!Objects.equals(shardId, o.shardId) || !mine.getKey().equals(theirs.getKey())) {
            throw new MessiNotCompatibleCursorException("Cursors of different shards cannot be compared");
        }
        int comparison = mine.getValue().numericSequenceNumber().compareTo(theirs.getValue().numericSequenceNumber());
        if (comparison != 0) {
            return comparison;
        }
        // at a message is before after it
        return mine.getValue().type().compareTo(theirs.getValue().type());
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
        boolean ofMessage;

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
                if (shard == null || !shard.isTextual() || encoded == null || !encoded.isObject()) {
                    throw new IllegalArgumentException("checkpoint is not valid: " + checkpoint);
                }
                Map<String, KinesisPosition> decoded = new LinkedHashMap<>();
                for (Iterator<Map.Entry<String, JsonNode>> fields = encoded.fields(); fields.hasNext(); ) {
                    Map.Entry<String, JsonNode> field = fields.next();
                    decoded.put(field.getKey(), KinesisPosition.decode(field.getValue().asText()));
                }
                this.shardId = shard.asText();
                this.positions = new TreeMap<>(decoded);
                this.ofMessage = node.path("message").asBoolean(false);
                if (ofMessage && decoded.size() != 1) {
                    throw new IllegalArgumentException("checkpoint is not valid: " + checkpoint);
                }
                this.type = MessiCursorStartingPointType.AT_PROVIDER_SEQUENCE;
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
