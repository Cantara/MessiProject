package no.cantara.messi.api;

import no.cantara.messi.protos.MessiMessage;

import java.util.List;

/**
 * A publish call stored some of its messages and not the others.
 * <p>
 * The two lists hold the messages as they were prepared for the provider, with their ULIDs. Publishing
 * {@link #unpublished()} again therefore keeps the ids.
 */
public class MessiPartialPublishException extends MessiException {

    private final transient List<MessiMessage> published;
    private final transient List<MessiMessage> unpublished;

    public MessiPartialPublishException(String message, Throwable cause, List<MessiMessage> published, List<MessiMessage> unpublished) {
        super(message, cause);
        this.published = List.copyOf(published);
        this.unpublished = List.copyOf(unpublished);
    }

    /**
     * @return the messages the provider accepted.
     */
    public List<MessiMessage> published() {
        return published;
    }

    /**
     * @return the messages that were not stored, or whose fate is unknown.
     */
    public List<MessiMessage> unpublished() {
        return unpublished;
    }
}
