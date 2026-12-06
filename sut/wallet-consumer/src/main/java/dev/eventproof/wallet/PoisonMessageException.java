package dev.eventproof.wallet;

/** A record that can never be processed as-is. Retried forever, so it blocks its partition. */
public class PoisonMessageException extends RuntimeException {

    public PoisonMessageException(String message) {
        super(message);
    }

    public PoisonMessageException(String message, Throwable cause) {
        super(message, cause);
    }
}
