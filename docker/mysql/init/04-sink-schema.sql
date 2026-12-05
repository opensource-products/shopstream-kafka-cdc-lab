-- Database `sink`: the downstream side, written by the Java consumers.
-- NOT captured by Debezium (the connector only includes `shop`).
-- This file runs last; the MySQL healthcheck queries sink.processed_events,
-- so "healthy" means every init script has finished.
CREATE DATABASE IF NOT EXISTS sink;
USE sink;

-- Durable idempotency (M6): one row per source change already applied.
-- event_id is derived from the source position, so a replay produces the same id.
CREATE TABLE processed_events (
  consumer_group VARCHAR(64)  NOT NULL,
  event_id       VARCHAR(255) NOT NULL,
  processed_at   TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (consumer_group, event_id)
);

-- Read model built from orders CDC (M6).
CREATE TABLE customer_order_summary (
  customer_id     BIGINT        NOT NULL PRIMARY KEY,
  order_count     INT           NOT NULL DEFAULT 0,
  lifetime_value  DECIMAL(14,2) NOT NULL DEFAULT 0,
  last_order_id   BIGINT        NULL,
  last_status     VARCHAR(16)   NULL,
  updated_at      TIMESTAMP(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
);

-- Current state per order, so updates/deletes can adjust the summary correctly.
CREATE TABLE order_state (
  order_id     BIGINT        NOT NULL PRIMARY KEY,
  customer_id  BIGINT        NOT NULL,
  status       VARCHAR(16)   NOT NULL,
  total_amount DECIMAL(12,2) NOT NULL,
  deleted      BOOLEAN       NOT NULL DEFAULT FALSE,
  source_version VARCHAR(64) NULL      -- binlog position of the last applied change (M9 stale guard)
);

-- Customer contact details projected from customers CDC (M6). The senders read it.
-- (Also created by the app at startup, for stacks initialised before M6.)
CREATE TABLE customer_contacts (
  customer_id      BIGINT       NOT NULL PRIMARY KEY,
  email            VARCHAR(255) NULL,
  phone            VARCHAR(32)  NULL,
  marketing_opt_in BOOLEAN      NOT NULL DEFAULT FALSE,
  deleted          BOOLEAN      NOT NULL DEFAULT FALSE,
  source_version   VARCHAR(64)  NULL,  -- binlog position of the last applied change (M9 stale guard)
  updated_at       TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
);

-- What the email/sms senders "sent" (M6/M8). UNIQUE stops a replay re-sending.
CREATE TABLE notifications_sent (
  notification_id VARCHAR(128) NOT NULL PRIMARY KEY,
  channel         ENUM('EMAIL','SMS') NOT NULL,
  recipient       VARCHAR(255) NOT NULL,
  template        VARCHAR(64)  NOT NULL,
  sent_at         TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
);

-- Invoices projected from invoices CDC (M7). wait-batch counts rows per batch_id.
-- (Also created by the app at startup, for stacks initialised before M7.)
CREATE TABLE invoice_ledger (
  invoice_id     BIGINT        NOT NULL PRIMARY KEY,
  order_id       BIGINT        NOT NULL,
  batch_id       VARCHAR(64)   NULL,
  invoice_number VARCHAR(32)   NOT NULL,
  amount         DECIMAL(12,2) NOT NULL,
  status         VARCHAR(16)   NOT NULL,
  projected_at   TIMESTAMP(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  KEY idx_ledger_batch (batch_id)
);

-- Output of the one-shot daily sales report (M7).
CREATE TABLE report_runs (
  batch_id       VARCHAR(64)   NOT NULL PRIMARY KEY,
  invoice_count  INT           NOT NULL,
  invoice_total  DECIMAL(14,2) NOT NULL,
  generated_at   TIMESTAMP(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
);
