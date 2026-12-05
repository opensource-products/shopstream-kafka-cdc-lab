package lab.shop.notify;

import java.math.BigDecimal;

/**
 * A DOMAIN event, designed for its consumers, derived from CDC row changes.
 *
 * Compare with the CDC event it came from: no before/after, no binlog positions, no table columns.
 * It says what HAPPENED in business terms ("order shipped"), not "a row in `orders` changed".
 *
 * @param notificationId deterministic (source event id + type): a re-delivered CDC event yields the SAME
 *                       id, so senders can recognise duplicates.
 */
public record Notification(
        String notificationId,
        String type,            // ORDER_PLACED, ORDER_PAID, ORDER_SHIPPED, ORDER_DELIVERED, ORDER_CANCELLED
        long orderId,
        long customerId,
        BigDecimal amount,
        String currency,
        String occurredAt,
        String sourceEventId) {
}
