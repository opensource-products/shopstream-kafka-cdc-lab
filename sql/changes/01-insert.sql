-- INSERT: a new customer places an order (one transaction -> several CDC events, op = "c").
-- Re-runnable: removes its own previous run first (those deletes produce CDC events too).
-- (Children first: the foreign keys are RESTRICT. M7's batch job may have invoiced order 1005.)
DELETE FROM invoices    WHERE order_id = 1005;
DELETE FROM order_items WHERE order_id = 1005;
DELETE FROM orders      WHERE id = 1005;
DELETE FROM customers   WHERE id = 6;

START TRANSACTION;
INSERT INTO customers (id, email, full_name, phone, password_hash, marketing_opt_in)
VALUES (6, 'farah@example.com', 'Farah Khan', '+15550000006', 'demo-hash-6', TRUE);

INSERT INTO orders (id, customer_id, status, total_amount, currency)
VALUES (1005, 6, 'PLACED', 338.99, 'USD');

INSERT INTO order_items (order_id, product_id, quantity, unit_price) VALUES
  (1005, 3, 1, 249.00),
  (1005, 1, 1,  89.99);
COMMIT;

SELECT id, customer_id, status, total_amount FROM orders WHERE id = 1005;
