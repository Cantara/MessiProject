package no.cantara.messi.kinesis;

/**
 * The sequence number of a message of Kinesis, {@code shardId-000000000000:4959...}: a number of Kinesis says little
 * without the Kinesis shard it is of, and several of those can make up a shard of Messi.
 *
 * @param kinesisShardId null when only the number is known
 */
record KinesisSequenceNumber(String kinesisShardId, String number) {

    static KinesisSequenceNumber parse(String sequenceNumber) {
        int colon = sequenceNumber.indexOf(':');
        return colon < 0
                ? new KinesisSequenceNumber(null, sequenceNumber)
                : new KinesisSequenceNumber(sequenceNumber.substring(0, colon), sequenceNumber.substring(colon + 1));
    }

    @Override
    public String toString() {
        return kinesisShardId == null ? number : kinesisShardId + ':' + number;
    }
}
