package no.cantara.messi.kinesis;

import java.math.BigInteger;
import java.util.Objects;

/**
 * Where to read one Kinesis shard from.
 *
 * @param type           how
 * @param sequenceNumber for {@code AT} and {@code AFTER}
 * @param timestamp      for {@code TIME}, in milliseconds
 */
record KinesisPosition(Type type, String sequenceNumber, long timestamp) {

    enum Type {
        /**
         * The oldest retained record.
         */
        OLDEST,
        /**
         * Records that arrive from now on. Not stored in a checkpoint: it is fixed as a time when used.
         */
        LATEST,
        TIME,
        AT,
        AFTER
    }

    static final KinesisPosition OLDEST = new KinesisPosition(Type.OLDEST, null, 0);
    static final KinesisPosition LATEST = new KinesisPosition(Type.LATEST, null, 0);

    static KinesisPosition time(long timestamp) {
        return new KinesisPosition(Type.TIME, null, timestamp);
    }

    static KinesisPosition at(String sequenceNumber, boolean inclusive) {
        Objects.requireNonNull(sequenceNumber);
        return new KinesisPosition(inclusive ? Type.AT : Type.AFTER, sequenceNumber, 0);
    }

    boolean hasSequenceNumber() {
        return sequenceNumber != null;
    }

    BigInteger numericSequenceNumber() {
        return new BigInteger(sequenceNumber);
    }

    String encode() {
        return switch (type) {
            case OLDEST -> "oldest";
            case TIME -> "time:" + timestamp;
            case AT -> "at:" + sequenceNumber;
            case AFTER -> "after:" + sequenceNumber;
            case LATEST -> throw new IllegalStateException("The position has no fixed place yet");
        };
    }

    static KinesisPosition decode(String encoded) {
        if (encoded.equals("oldest")) {
            return OLDEST;
        }
        int colon = encoded.indexOf(':');
        String type = colon < 0 ? "" : encoded.substring(0, colon);
        String value = encoded.substring(colon + 1);
        return switch (type) {
            case "time" -> time(Long.parseLong(value));
            case "at" -> at(new BigInteger(value).toString(), true);
            case "after" -> at(new BigInteger(value).toString(), false);
            default -> throw new IllegalArgumentException("Not a position: " + encoded);
        };
    }
}
