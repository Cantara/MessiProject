package no.cantara.messi.api;

/**
 * Another writer wrote the same shard. The losing producer must be closed; what it had not stored is not stored.
 */
public class MessiWriterConflictException extends MessiException {

    public MessiWriterConflictException() {
    }

    public MessiWriterConflictException(String message) {
        super(message);
    }

    public MessiWriterConflictException(String message, Throwable cause) {
        super(message, cause);
    }

    public MessiWriterConflictException(Throwable cause) {
        super(cause);
    }
}
