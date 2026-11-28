package no.cantara.messi.api;

/**
 * Base class of the exceptions Messi throws. All of them are unchecked.
 */
public class MessiException extends RuntimeException {

    public MessiException() {
    }

    public MessiException(String message) {
        super(message);
    }

    public MessiException(String message, Throwable cause) {
        super(message, cause);
    }

    public MessiException(Throwable cause) {
        super(cause);
    }
}
