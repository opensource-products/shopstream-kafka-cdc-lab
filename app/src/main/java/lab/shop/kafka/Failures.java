package lab.shop.kafka;

import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import lab.shop.cdc.Rows;
import org.apache.kafka.common.errors.RetriableException;

/**
 * Decides what a failure MEANS, which decides what the loop does with it:
 *
 *   POISON     the record is bad        -> dead-letter it, commit past it, keep going
 *   TRANSIENT  the world is briefly bad -> retry the SAME record with backoff (never dead-letter:
 *                                          the record is fine, and DLQ-ing it would lose good data)
 *   FATAL      a bug or unknown error   -> stop without committing; a human must look
 */
public final class Failures {

    public enum Kind { POISON, TRANSIENT, FATAL }

    public static Kind classify(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof PoisonRecordException || c instanceof Rows.MissingColumnException) {
                return Kind.POISON;
            }
            if (c instanceof SQLTransientException || c instanceof SQLRecoverableException
                    || c instanceof RetriableException) {
                return Kind.TRANSIENT;
            }
            // SQLState class 08 = connection exception (server down, connection lost, refused).
            if (c instanceof SQLException sql && sql.getSQLState() != null && sql.getSQLState().startsWith("08")) {
                return Kind.TRANSIENT;
            }
        }
        return Kind.FATAL;
    }

    /** Exponential backoff: 1, 2, 4, 8, 15, 15, ... seconds. */
    public static long backoffMs(int attempt) {
        long ms = 1000L << Math.min(Math.max(attempt - 1, 0), 4);
        return Math.min(ms, 15_000L);
    }

    private Failures() {
    }
}
