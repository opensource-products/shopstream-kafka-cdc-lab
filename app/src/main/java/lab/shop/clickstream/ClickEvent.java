package lab.shop.clickstream;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * An application event: produced by our own Java code, NOT by Debezium.
 * This is the shape we control. Compare it with the CDC envelope in M5.
 *
 * @param seq per-customer sequence number, so a reader can see ordering per key
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ClickEvent(
        String eventId,
        int customerId,
        String type,
        String page,
        String sku,
        int seq,
        String ts) {
}
