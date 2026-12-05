-- DELETE: remove one order line and a customer with no orders.
-- Each delete produces TWO Kafka records: a "d" event (before = old row, after = null)
-- and then a TOMBSTONE (same key, null value) so compaction can drop the key.
DELETE FROM order_items WHERE order_id = 1005 AND product_id = 1;

-- Customer 5 (Elena) has no orders, so the RESTRICT foreign keys allow it.
-- Re-runnable: re-create her first if a previous run deleted her.
INSERT IGNORE INTO customers (id, email, full_name, phone, password_hash, marketing_opt_in)
VALUES (5, 'elena@example.com', 'Elena Rossi', NULL, 'demo-hash-5', TRUE);
DELETE FROM customers WHERE id = 5;

SELECT COUNT(*) AS items_left_on_1005 FROM order_items WHERE order_id = 1005;
