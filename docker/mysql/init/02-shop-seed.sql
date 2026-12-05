-- Seed data. Debezium will see these rows during its initial SNAPSHOT (op = "r"),
-- not as inserts, because they exist before the connector starts (M5).
USE shop;

-- password_hash values are fake placeholders, not real hashes.
INSERT INTO customers (id, email, full_name, phone, password_hash, marketing_opt_in) VALUES
  (1, 'asha@example.com',   'Asha Verma',    '+15550000001', 'demo-hash-1', TRUE),
  (2, 'ben@example.com',    'Ben Carter',    NULL,           'demo-hash-2', FALSE),
  (3, 'chen@example.com',   'Chen Li',       '+15550000003', 'demo-hash-3', TRUE),
  (4, 'diego@example.com',  'Diego Alvarez', '+15550000004', 'demo-hash-4', FALSE),
  (5, 'elena@example.com',  'Elena Rossi',   NULL,           'demo-hash-5', TRUE);

INSERT INTO products (id, sku, name, price, stock, active) VALUES
  (1, 'KB-101',  'Mechanical Keyboard', 89.99, 50,  TRUE),
  (2, 'MS-202',  'Wireless Mouse',      29.50, 120, TRUE),
  (3, 'MN-303',  '27in Monitor',       249.00, 15,  TRUE),
  (4, 'HD-404',  'USB-C Hub',           39.95, 80,  TRUE),
  (5, 'HS-505',  'Noise-Cancel Headset',129.00, 30, TRUE),
  (6, 'CB-606',  'Cable Bundle',         9.99, 0,   FALSE);

INSERT INTO orders (id, customer_id, status, total_amount, currency) VALUES
  (1001, 1, 'PAID',      119.49, 'USD'),
  (1002, 2, 'PLACED',    249.00, 'USD'),
  (1003, 3, 'SHIPPED',   168.95, 'USD'),
  (1004, 1, 'DELIVERED',  29.50, 'USD');

INSERT INTO order_items (order_id, product_id, quantity, unit_price) VALUES
  (1001, 1, 1, 89.99), (1001, 2, 1, 29.50),
  (1002, 3, 1, 249.00),
  (1003, 5, 1, 129.00), (1003, 4, 1, 39.95),
  (1004, 2, 1, 29.50);

INSERT INTO invoices (order_id, batch_id, invoice_number, amount, status) VALUES
  (1001, NULL, 'INV-2026-0001', 119.49, 'PAID'),
  (1004, NULL, 'INV-2026-0002',  29.50, 'PAID');
