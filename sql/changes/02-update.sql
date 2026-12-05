-- UPDATE: order 1005 is paid, then shipped; a product price changes (op = "u", before AND after).
-- Re-runnable: each run walks 1005 through PLACED -> PAID -> SHIPPED again.
UPDATE orders SET status = 'PLACED' WHERE id = 1005;
UPDATE orders SET status = 'PAID'    WHERE id = 1005;
UPDATE orders SET status = 'SHIPPED' WHERE id = 1005;

-- Toggle the keyboard price between 89.99 and 84.99 so every run changes a value.
UPDATE products SET price = IF(price = 89.99, 84.99, 89.99) WHERE id = 1;

-- A no-op update: same value, so MySQL writes NO row event and Debezium emits NOTHING.
UPDATE customers SET full_name = full_name WHERE id = 1;

SELECT id, status FROM orders WHERE id = 1005;
SELECT id, sku, price FROM products WHERE id = 1;
