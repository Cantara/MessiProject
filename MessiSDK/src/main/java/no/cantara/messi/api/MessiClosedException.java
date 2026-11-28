package no.cantara.messi.api;

/**
 * The client, topic, shard, producer or consumer was closed before or during the call.
 */
public class MessiClosedException extends MessiException {

    public MessiClosedException() {
    }

    public MessiClosedException(String message) {
        super(message);
    }

    public MessiClosedException(String message, Throwable cause) {
        super(message, cause);
    }

    public MessiClosedException(Throwable cause) {
        super(cause);
    }
}
