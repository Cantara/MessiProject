package no.cantara.messi.api;

/**
 * A cursor belongs to another provider or shard, or is of a kind that cannot be used for the operation.
 */
public class MessiNotCompatibleCursorException extends MessiException {

    public MessiNotCompatibleCursorException() {
    }

    public MessiNotCompatibleCursorException(String message) {
        super(message);
    }

    public MessiNotCompatibleCursorException(String message, Throwable cause) {
        super(message, cause);
    }

    public MessiNotCompatibleCursorException(Throwable cause) {
        super(cause);
    }
}
