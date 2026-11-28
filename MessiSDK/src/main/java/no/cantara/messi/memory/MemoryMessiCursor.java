package no.cantara.messi.memory;

import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiCursor;
import no.cantara.messi.api.MessiCursorStartingPointType;
import no.cantara.messi.api.MessiNotCompatibleCursorException;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

public class MemoryMessiCursor implements MessiCursor {

    final String shardId;
    final MessiCursorStartingPointType type;
    final Instant timestamp;
    final String sequenceNumber;
    /**
     * Need not exactly match an existing ulid-value.
     */
    final ULID.Value ulid;
    final String externalId;
    final Instant externalIdTimestamp;
    final Duration externalIdTimestampTolerance;
    /**
     * Whether the message at the position is read.
     */
    final boolean inclusive;

    private MemoryMessiCursor(Builder builder) {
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
        if (type != MessiCursorStartingPointType.AT_ULID || ulid == null) {
            throw new IllegalStateException("Unable to checkpoint cursor that is not created from a compatible consumer");
        }
        // shard 0 is left out, so that a checkpoint of a topic with one shard stays as it was
        return ulid + ":" + inclusive + (shardId == null || shardId.equals("0") ? "" : ":" + shardId);
    }

    @Override
    public int compareTo(MessiCursor other) throws NullPointerException, MessiNotCompatibleCursorException {
        Objects.requireNonNull(other);
        if (!(other instanceof MemoryMessiCursor)) {
            throw new MessiNotCompatibleCursorException("Not a cursor of the memory provider: " + other);
        }
        MemoryMessiCursor o = (MemoryMessiCursor) other;
        if (type != MessiCursorStartingPointType.AT_ULID || o.type != MessiCursorStartingPointType.AT_ULID) {
            throw new MessiNotCompatibleCursorException("Only cursors at a ULID can be compared");
        }
        if (shardId != null && o.shardId != null && !shardId.equals(o.shardId)) {
            throw new MessiNotCompatibleCursorException("Cursors of different shards cannot be compared");
        }
        int comparison = ulid.compareTo(o.ulid);
        if (comparison != 0) {
            return comparison;
        }
        // at a message is before after it
        return inclusive == o.inclusive ? 0 : inclusive ? -1 : 1;
    }

    @Override
    public String toString() {
        return "MemoryMessiCursor{shardId=" + shardId + ", type=" + type + ", ulid=" + ulid + ", inclusive=" + inclusive + '}';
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
            String[] parts = checkpoint.split(":", -1);
            if (parts.length < 2 || parts.length > 3 || !(parts[1].equals("true") || parts[1].equals("false"))) {
                throw new IllegalArgumentException("checkpoint is not valid: " + checkpoint);
            }
            this.type = MessiCursorStartingPointType.AT_ULID;
            this.ulid = ULID.parseULID(parts[0]);
            this.inclusive = Boolean.parseBoolean(parts[1]);
            this.shardId = parts.length == 3 ? parts[2] : "0"; // a consumer of another shard refuses the cursor
            return this;
        }

        @Override
        public MemoryMessiCursor build() {
            Objects.requireNonNull(type, "the cursor has no starting point");
            return new MemoryMessiCursor(this);
        }
    }
}
