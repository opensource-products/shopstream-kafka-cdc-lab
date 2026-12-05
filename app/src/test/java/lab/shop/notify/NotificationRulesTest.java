package lab.shop.notify;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import lab.shop.cdc.ChangeEvent;
import lab.shop.cdc.DebeziumEnvelopeParser;
import lab.shop.cdc.ParseResult;
import org.junit.jupiter.api.Test;

/** CDC row change -> business event rules. */
class NotificationRulesTest {

    private static ChangeEvent event(String op, String before, String after) {
        String src = "{\"name\":\"shop.cdc\",\"table\":\"orders\",\"file\":\"f\",\"pos\":1,\"row\":0,\"snapshot\":\"false\"}";
        String v = "{\"op\":\"" + op + "\",\"before\":" + before + ",\"after\":" + after + ",\"source\":" + src + "}";
        return ((ParseResult.Change) new DebeziumEnvelopeParser().parse("{\"id\":1}", v)).event();
    }

    private static String row(String status, String total) {
        return "{\"id\":1,\"customer_id\":6,\"status\":\"" + status + "\",\"total_amount\":\"" + total + "\"}";
    }

    @Test
    void rules() {
        assertEquals("ORDER_PLACED", NotificationService.notificationType(event("c", "null", row("PLACED", "1"))));
        assertEquals("ORDER_SHIPPED", NotificationService.notificationType(event("u", row("PAID", "1"), row("SHIPPED", "1"))));
        assertNull(NotificationService.notificationType(event("u", row("PAID", "1"), row("PAID", "2"))),
                "a total change is not a status change");
        assertNull(NotificationService.notificationType(event("r", "null", row("PAID", "1"))), "snapshot rows are not news");
        assertNull(NotificationService.notificationType(event("d", row("PAID", "1"), "null")));
    }
}
