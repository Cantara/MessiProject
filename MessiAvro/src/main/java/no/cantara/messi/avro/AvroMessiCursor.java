package no.cantara.messi.avro;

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
import java.util.Objects;

/**
 * A cursor of the Avro engine. Its checkpoint is a JSON object with the ULID, the sequence number or both, whether
 * the message at that position is read, and the shard if it is not {@code 0}.
 */
public class AvroMessiCursor implements MessiCursor {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    final String shardId;
    final MessiCursorStartingPointType type;
    final Instant timestamp;
    final String sequenceNumber;
    final ULID.Value ulid;
    final String externalId;
    final Instant externalIdTimestamp;
    final Duration externalIdTimestampTolerance;
    final boolean inclusive;

    private AvroMessiCursor(Builder builder) {
        this.shardId = builder.shardId;
        this.type = builder.type;
        this.timestamp = builder.timestamp;
        this.sequenceNumber = builder.sequenceNumber;
        this.ulid = builder.ulid;
        this.externalId = builder.externalId;
        this.externalIdTimestamp = builder.externalIdTimestamp;
        this.externalIdTimestampTolerance = builder.externalIdTimestampTolerance;
        this.inclusive = builder.inclusive;
    }

    @Override
    public String checkpoint() {
        if (type != MessiCursorStartingPointType.AT_ULID && type != MessiCursorStartingPointType.AT_PROVIDER_SEQUENCE) {
            throw new IllegalStateException("Only a cursor at a message or a position can be checkpointed, not " + type);
        }
        ObjectNode node = MAPPER.createObjectNode();
        if (ulid != null) {
            node.put("ulid", ulid.toString());
        }
        if (sequenceNumber != null) {
            node.put("sequenceNumber", sequenceNumber);
        }
        node.put("inclusive", inclusive);
        if (shardId != null && !shardId.equals("0")) {
            node.put("shard", shardId); // left out for shard 0, as in 1.0
        }
        return node.toString();
    }

    /**
     * Compare by sequence number where both cursors have one, as it follows the order of the shard even when ULIDs set
     * by callers do not; otherwise by ULID.
     */
    @Override
    public int compareTo(MessiCursor other) throws NullPointerException, MessiNotCompatibleCursorException {
        Objects.requireNonNull(other);
        if (!(other instanceof AvroMessiCursor)) {
            throw new MessiNotCompatibleCursorException("Not a cursor of the Avro engine: " + other);
        }
        AvroMessiCursor o = (AvroMessiCursor) other;
        if (shardId != null && o.shardId != null && !shardId.equals(o.shardId)) {
            throw new MessiNotCompatibleCursorException("Cursors of different shards cannot be compared");
        }
        int comparison;
        if (sequenceNumber != null && o.sequenceNumber != null) {
            comparison = Long.compare(Long.parseLong(sequenceNumber), Long.parseLong(o.sequenceNumber));
        } else if (ulid != null && o.ulid != null) {
            comparison = ulid.compareTo(o.ulid);
        } else {
            throw new MessiNotCompatibleCursorException("Both cursors need a sequence number or a ULID: " + this + ", " + o);
        }
        if (comparison != 0) {
            return comparison;
        }
        // at a message is before after it
        return inclusive == o.inclusive ? 0 : inclusive ? -1 : 1;
    }

    @Override
    public String toString() {
        return "AvroMessiCursor{shardId=" + shardId + ", type=" + type + ", sequenceNumber=" + sequenceNumber
                + ", ulid=" + ulid + ", inclusive=" + inclusive + '}';
    }

    public static class Builder implements MessiCursor.Builder {

        String shardId;
        MessiCursorStartingPointType type;
        Instant timestamp;
        String sequenceNumber;
        ULID.Value ulid;
        String externalId;
        Instant externalIdTimestamp;
        Duration externalIdTimestampTolerance;
        boolean inclusive;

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
                JsonNode node = MAPPER.readTree(checkpoint);
                if (node == null || !node.isObject() || !node.path("inclusive").isBoolean()
                        || (!node.has("ulid") && !node.has("sequenceNumber"))) {
                    throw new IllegalArgumentException("checkpoint is not valid: " + checkpoint);
                }
                if (node.has("sequenceNumber")) {
                    String sequence = node.get("sequenceNumber").asText();
                    Long.parseLong(sequence);
                    providerSequenceNumber(sequence);
                }
                if (node.has("ulid")) {
                    ulid(ULID.parseULID(node.get("ulid").asText()));
                }
                shardId(node.path("shard").asText("0")); // a consumer of another shard refuses the cursor
                return inclusive(node.get("inclusive").booleanValue());
            } catch (JsonProcessingException e) {
                throw new IllegalArgumentException("checkpoint is not valid: " + checkpoint, e);
            }
        }

        @Override
        public AvroMessiCursor build() {
            Objects.requireNonNull(type, "the cursor has no starting point");
            return new AvroMessiCursor(this);
        }
    }
}
