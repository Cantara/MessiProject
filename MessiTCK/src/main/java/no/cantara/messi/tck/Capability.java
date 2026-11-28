package no.cantara.messi.tck;

/**
 * What a provider declares it can do. A test that needs a capability the provider lacks is skipped, and for the
 * capabilities that a caller can ask for, another test checks that the provider refuses cleanly.
 */
public enum Capability {
    /**
     * Streaming consumers.
     */
    STREAMING,
    /**
     * Queuing consumers.
     */
    QUEUING,
    /**
     * Published messages can be received. Only the discarding provider lacks it.
     */
    RETAINS,
    /**
     * The metadata store keeps what is put.
     */
    METADATA,
    /**
     * {@code lastMessage} and the cursors around the last message.
     */
    LAST_MESSAGE,
    /**
     * Cursors can be compared.
     */
    CURSOR_COMPARE,
    EXTERNAL_ID_CURSOR,
    PROVIDER_TIME_CURSOR,
    PROVIDER_SEQUENCE_CURSOR,
    SEEK,
    /**
     * A message that is not acked is delivered again. The client under test must be configured with a visibility
     * timeout of a few seconds at most.
     */
    REDELIVERY,
    /**
     * The topic has more than one shard.
     */
    MULTI_SHARD
}
