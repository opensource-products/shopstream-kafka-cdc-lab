-- M14: transactional outbox. A service writes its business EVENT into this table in the SAME transaction
-- as its state change; Debezium's Outbox Event Router streams each row to a domain-event topic.
-- (Existing stacks get this via scripts/outbox-setup.sh, since init scripts only run on an empty volume.)
-- Named 03b so it runs BEFORE 04-sink-schema.sql, whose table the MySQL healthcheck waits for.
CREATE TABLE IF NOT EXISTS shop.outbox_events (
  id             CHAR(36)     NOT NULL PRIMARY KEY,   -- event id (UUID): consumers dedupe on it
  aggregate_type VARCHAR(64)  NOT NULL,               -- routes the event: 'order' -> topic shop.events.order
  aggregate_id   VARCHAR(64)  NOT NULL,               -- Kafka key: one order's events share a partition, in order
  type           VARCHAR(64)  NOT NULL,               -- ORDER_PLACED, ORDER_SHIPPED, ...
  payload        JSON         NOT NULL,               -- the event body, designed for consumers
  created_at     TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
);
