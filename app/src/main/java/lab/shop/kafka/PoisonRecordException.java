package lab.shop.kafka;

/**
 * Thrown by a handler when a RECORD is the problem (not the infrastructure): it can't be parsed,
 * lacks a required column, or refers to data that doesn't exist. Retrying it would fail the same way
 * forever and block its partition, so the poll loop sends it to the dead-letter topic and moves on.
 */
public final class PoisonRecordException extends RuntimeException {

    public PoisonRecordException(String reason) {
        super(reason);
    }

    public PoisonRecordException(String reason, Throwable cause) {
        super(reason, cause);
    }
}
