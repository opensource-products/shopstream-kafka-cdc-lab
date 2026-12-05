-- Source database `shop`: the ecommerce OLTP schema that Debezium captures.
-- Every table has a primary key: Debezium uses it as the Kafka record key.
-- Foreign keys are RESTRICT, never CASCADE: MySQL does not write cascaded deletes
-- to the binlog as separate row events, so CDC would never see them.
CREATE DATABASE IF NOT EXISTS shop;
USE shop;

CREATE TABLE customers (
  id               BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  email            VARCHAR(255) NOT NULL UNIQUE,
  full_name        VARCHAR(255) NOT NULL,
  phone            VARCHAR(32)  NULL,              -- NULL = no SMS possible
  password_hash    VARCHAR(255) NOT NULL,          -- excluded from CDC (M5)
  marketing_opt_in BOOLEAN      NOT NULL DEFAULT FALSE,
  created_at       TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at       TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
);

CREATE TABLE products (
  id          BIGINT        NOT NULL AUTO_INCREMENT PRIMARY KEY,
  sku         VARCHAR(64)   NOT NULL UNIQUE,
  name        VARCHAR(255)  NOT NULL,
  price       DECIMAL(10,2) NOT NULL,
  stock       INT           NOT NULL DEFAULT 0,
  active      BOOLEAN       NOT NULL DEFAULT TRUE,
  created_at  TIMESTAMP(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at  TIMESTAMP(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
);

CREATE TABLE orders (
  id            BIGINT        NOT NULL AUTO_INCREMENT PRIMARY KEY,
  customer_id   BIGINT        NOT NULL,
  status        ENUM('PLACED','PAID','SHIPPED','DELIVERED','CANCELLED') NOT NULL DEFAULT 'PLACED',
  total_amount  DECIMAL(12,2) NOT NULL DEFAULT 0,
  currency      CHAR(3)       NOT NULL DEFAULT 'USD',
  created_at    TIMESTAMP(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at    TIMESTAMP(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers(id) ON DELETE RESTRICT
);

CREATE TABLE order_items (
  id          BIGINT        NOT NULL AUTO_INCREMENT PRIMARY KEY,
  order_id    BIGINT        NOT NULL,
  product_id  BIGINT        NOT NULL,
  quantity    INT           NOT NULL,
  unit_price  DECIMAL(10,2) NOT NULL,
  CONSTRAINT fk_items_order   FOREIGN KEY (order_id)   REFERENCES orders(id)   ON DELETE RESTRICT,
  CONSTRAINT fk_items_product FOREIGN KEY (product_id) REFERENCES products(id) ON DELETE RESTRICT
);

CREATE TABLE invoices (
  id              BIGINT        NOT NULL AUTO_INCREMENT PRIMARY KEY,
  order_id        BIGINT        NOT NULL UNIQUE,     -- one invoice per order
  batch_id        VARCHAR(64)   NULL,                -- which invoice-batch run created it (M7)
  invoice_number  VARCHAR(32)   NOT NULL UNIQUE,
  amount          DECIMAL(12,2) NOT NULL,
  status          ENUM('ISSUED','PAID','VOID') NOT NULL DEFAULT 'ISSUED',
  issued_at       TIMESTAMP(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  CONSTRAINT fk_invoices_order FOREIGN KEY (order_id) REFERENCES orders(id) ON DELETE RESTRICT
);

-- Completion signal for M7: the batch job flips status to COMPLETED in the SAME
-- transaction as its last write. Debezium streams that row like any other.
CREATE TABLE batch_runs (
  batch_id        VARCHAR(64)  NOT NULL PRIMARY KEY,
  job_name        VARCHAR(64)  NOT NULL,
  status          ENUM('RUNNING','COMPLETED','FAILED') NOT NULL,
  expected_count  INT          NOT NULL DEFAULT 0,
  started_at      TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  completed_at    TIMESTAMP(3) NULL
);
