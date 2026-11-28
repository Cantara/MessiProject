package no.cantara.messi.api;

/**
 * No message with the external id of a cursor was found within the cursor's time window.
 */
public class MessiNoSuchExternalIdException extends MessiException {

    public MessiNoSuchExternalIdException() {
    }

    public MessiNoSuchExternalIdException(String message) {
        super(message);
    }

    public MessiNoSuchExternalIdException(String message, Throwable cause) {
        super(message, cause);
    }

    public MessiNoSuchExternalIdException(Throwable cause) {
        super(cause);
    }
}
