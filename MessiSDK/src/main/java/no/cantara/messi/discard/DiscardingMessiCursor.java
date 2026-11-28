package no.cantara.messi.discard;

import de.huxhorn.sulky.ulid.ULID;
import no.cantara.messi.api.MessiCursor;
import no.cantara.messi.api.MessiNotCompatibleCursorException;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * The only position of a topic that keeps nothing.
 */
public class DiscardingMessiCursor implements MessiCursor {

    private static final String CHECKPOINT = "discard";

    @Override
    public String checkpoint() {
        return CHECKPOINT;
    }

    @Override
    public int compareTo(MessiCursor other) throws NullPointerException, MessiNotCompatibleCursorException {
        Objects.requireNonNull(other);
        if (!(other instanceof DiscardingMessiCursor)) {
            throw new MessiNotCompatibleCursorException("Not a cursor of the discard provider: " + other);
        }
        return 0;
    }

    static class Builder implements MessiCursor.Builder {
        @Override
        public Builder shardId(String shardId) {
            return this;
        }

        @Override
        public Builder now() {
            return this;
        }

        @Override
        public Builder oldest() {
            return this;
        }

        @Override
        public Builder providerTimestamp(Instant timestamp) {
            return this;
        }

        @Override
        public Builder providerSequenceNumber(String sequenceNumber) {
            return this;
        }

        @Override
        public Builder ulid(ULID.Value ulid) {
            return this;
        }

        @Override
        public Builder externalId(String externalId, Instant externalIdTimestamp, Duration externalIdTimestampTolerance) {
            return this;
        }

        @Override
        public Builder inclusive(boolean inclusive) {
            return this;
        }

        @Override
        public Builder checkpoint(String checkpoint) {
            if (!CHECKPOINT.equals(checkpoint)) {
                throw new IllegalArgumentException("checkpoint is not valid: " + checkpoint);
            }
            return this;
        }

        @Override
        public DiscardingMessiCursor build() {
            return new DiscardingMessiCursor();
        }
    }
}
