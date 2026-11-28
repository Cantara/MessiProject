package no.cantara.messi.api;

import no.cantara.messi.protos.MessiMessage;

import java.util.concurrent.CompletableFuture;

/**
 * A received message that waits for its ack.
 */
public interface MessiQueuingAsyncMessageHandle {

    /**
     * @return the received message.
     */
    MessiMessage message();

    /**
     * Remove the message from the queue, so that it is not delivered again.
     *
     * @return a future that completes when the provider has accepted the ack
     */
    CompletableFuture<Void> ack();
}
