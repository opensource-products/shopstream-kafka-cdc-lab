package lab.shop.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

/** The domain event contract: explicit type, stable id, only what consumers need. */
class OrderEventsTest {

    private static final Instant AT = Instant.parse("2026-12-06T06:01:16Z");

    @Test
    void placedEventCarriesTheBusinessFacts() {
        ObjectNode e = OrderEvents.placed("ev-1", 2001, 3, new BigDecimal("42.00"), "USD", AT);
        assertEquals("ev-1", e.get("eventId").asText());
        assertEquals("ORDER_PLACED", e.get("type").asText());
        assertEquals(2001, e.get("orderId").asLong());
        assertEquals(3, e.get("customerId").asLong());
        assertEquals("42.00", e.get("amount").asText(), "money as an exact decimal string, never a double");
        assertEquals("USD", e.get("currency").asText());
        assertEquals("2026-12-06T06:01:16Z", e.get("occurredAt").asText());
        assertFalse(e.has("before"), "no CDC envelope: a domain event is not a row change");
    }

    @Test
    void shippedEventIsSmall() {
        ObjectNode e = OrderEvents.shipped("ev-2", 2001, AT);
        assertEquals("ORDER_SHIPPED", e.get("type").asText());
        assertEquals(2001, e.get("orderId").asLong());
        assertEquals(4, e.size());
    }

    @Test
    void routingConstants() {
        assertEquals("shop.events.order", OrderEvents.TOPIC);
        assertEquals("order", OrderEvents.AGGREGATE);
    }

    @Test
    void headerLookup() {
        ConsumerRecord<String, String> r = new ConsumerRecord<>("t", 0, 0L, "2001", "{}");
        r.headers().add("eventType", "ORDER_PLACED".getBytes(StandardCharsets.UTF_8));
        r.headers().add("id", null);
        assertEquals("ORDER_PLACED", OutboxCheck.header(r, "eventType"));
        assertNull(OutboxCheck.header(r, "id"));
        assertNull(OutboxCheck.header(r, "absent"));
    }
}
