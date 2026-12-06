package lab.shop.monitor;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

class LagMathTest {

    @Test
    void lagInMessages() {
        assertEquals(5, LagMath.lagMessages(10, 15));
        assertEquals(0, LagMath.lagMessages(15, 15));
        assertEquals(0, LagMath.lagMessages(20, 15), "never negative (committed ahead after a topic reset)");
    }

    @Test
    void lagInSecondsIsTheAgeOfTheOldestUnreadRecord() {
        assertEquals(90.0, LagMath.lagSeconds(10, 15, 1_000, 91_000));
        assertEquals(0.0, LagMath.lagSeconds(15, 15, 1_000, 91_000), "caught up = no lag, whatever the timestamps");
        assertEquals(0.0, LagMath.lagSeconds(10, 15, -1, 91_000), "unknown timestamp (e.g. deleted by retention)");
        assertEquals(0.0, LagMath.lagSeconds(10, 15, 95_000, 91_000), "clock skew never yields negative lag");
        assertEquals(0.5, LagMath.lagSeconds(10, 15, 90_500, 91_000));
        assertEquals(5.0, LagMath.lagSeconds(10, 15, 0, 5_000), "timestamp 0 (epoch) is a real timestamp, not 'unknown'");
    }

    @Test
    void prometheusTextFormat() {
        String out = LagMath.gauge("kafka_consumergroup_lag_seconds", "Age of oldest unread.",
                List.of("group", "topic", "partition"),
                List.of(new LagMath.Sample(List.of("projector", "shop.cdc.shop.orders", "0"), 12.5),
                        new LagMath.Sample(List.of("a\"b", "t", "1"), 3)));
        assertEquals("""
                # HELP kafka_consumergroup_lag_seconds Age of oldest unread.
                # TYPE kafka_consumergroup_lag_seconds gauge
                kafka_consumergroup_lag_seconds{group="projector",topic="shop.cdc.shop.orders",partition="0"} 12.500
                kafka_consumergroup_lag_seconds{group="a\\"b",topic="t",partition="1"} 3
                """, out);
        assertEquals("# HELP up x\n# TYPE up gauge\nup 1\n",
                LagMath.gauge("up", "x", List.of(), List.of(new LagMath.Sample(List.of(), 1))));
    }

    @Test
    void escapingAndFormatting() {
        assertEquals("a\\\\b\\nc", LagMath.escape("a\\b\nc"));
        assertEquals("7", LagMath.format(7.0));
        assertEquals("0.125", LagMath.format(0.125));
        assertEquals("999999999999999", LagMath.format(999_999_999_999_999.0));
        assertEquals("1000000000000000.000", LagMath.format(1e15), "huge values keep the decimal form");
    }
}
