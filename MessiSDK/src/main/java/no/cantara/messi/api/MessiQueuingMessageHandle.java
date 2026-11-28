package no.cantara.messi.api;

import no.cantara.messi.protos.MessiMessage;

/**
 * A received message that waits for its ack.
 */
public interface MessiQueuingMessageHandle {

    /**
     * @return the received message.
     */
    MessiMessage message();

    /**
     * Remove the message from the queue, so that it is not delivered again. Returns when the provider has accepted the
     * ack.
     *
     * @throws MessiException if the ack failed; the message is then delivered again
     */
    void ack();
}
