package no.cantara.messi.api;

/**
 * The entry point to one messaging provider. Obtain it with
 * {@code ProviderLoader.configure(applicationProperties, alias, MessiClientFactory.class)}.
 * <p>
 * A client is thread-safe. Closing it closes every topic, shard, producer and consumer created through it.
 * Closing is idempotent. See {@code docs/contract.md} for the rules all providers follow.
 */
public interface MessiClient extends AutoCloseable {

    /**
     * Returns the topic with the given name. Topics are used to create producers and consumers. The returned
     * {@link MessiTopic} is a client-side handle of the topic, not the topic itself: closing it does not delete
     * anything.
     *
     * @param name the provider-independent name of the topic. Naming schemes of a technology (stream or queue
     *             prefixes, folders) are configured on the client.
     * @return a handle of the topic with the given name
     * @throws MessiClosedException if the client is closed
     */
    MessiTopic topicOf(String name);

    /**
     * @return whether the client is closed.
     */
    boolean isClosed();

    @Override
    void close();
}
