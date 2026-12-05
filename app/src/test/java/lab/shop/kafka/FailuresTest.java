package lab.shop.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLSyntaxErrorException;
import java.sql.SQLTransientConnectionException;
import lab.shop.cdc.Rows;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;

class FailuresTest {

    @Test
    void badRecordsArePoison() {
        assertEquals(Failures.Kind.POISON, Failures.classify(new PoisonRecordException("bad")));
        assertEquals(Failures.Kind.POISON, Failures.classify(new Rows.MissingColumnException("no col")));
        assertEquals(Failures.Kind.POISON,
                Failures.classify(new IllegalStateException("wrapped", new PoisonRecordException("bad"))));
    }

    @Test
    void infrastructureProblemsAreTransient() {
        assertEquals(Failures.Kind.TRANSIENT, Failures.classify(new SQLTransientConnectionException("down")));
        assertEquals(Failures.Kind.TRANSIENT, Failures.classify(new SQLRecoverableException("lost")));
        // MySQL "Communications link failure" / connection refused: SQLState class 08
        assertEquals(Failures.Kind.TRANSIENT, Failures.classify(new SQLNonTransientConnectionException("refused", "08S01")));
        assertEquals(Failures.Kind.TRANSIENT, Failures.classify(new SQLException("x", "08001")));
        assertEquals(Failures.Kind.TRANSIENT, Failures.classify(new TimeoutException("broker")));
        assertEquals(Failures.Kind.TRANSIENT, Failures.classify(new RuntimeException("w", new SQLRecoverableException("lost"))));
    }

    @Test
    void everythingElseIsFatal() {
        assertEquals(Failures.Kind.FATAL, Failures.classify(new SQLSyntaxErrorException("bug", "42000")));
        assertEquals(Failures.Kind.FATAL, Failures.classify(new SQLIntegrityConstraintViolationException("dup", "23000")));
        assertEquals(Failures.Kind.FATAL, Failures.classify(new SQLException("no state")));
        assertEquals(Failures.Kind.FATAL, Failures.classify(new NullPointerException()));
    }

    @Test
    void backoffDoublesThenCaps() {
        assertEquals(1000, Failures.backoffMs(1));
        assertEquals(2000, Failures.backoffMs(2));
        assertEquals(4000, Failures.backoffMs(3));
        assertEquals(8000, Failures.backoffMs(4));
        assertEquals(15000, Failures.backoffMs(5));
        assertEquals(15000, Failures.backoffMs(50));
        assertEquals(1000, Failures.backoffMs(0));
    }
}
