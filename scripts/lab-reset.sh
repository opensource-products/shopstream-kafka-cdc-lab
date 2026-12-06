#!/usr/bin/env bash
# Put the lab back to its starting state WITHOUT wiping Docker volumes (faster than `make clean`):
#   - stop any running app containers (scripts/app.sh)
#   - reset the Debezium connector: stop, delete offsets, delete it, delete shop.cdc.* topics
#   - delete the app topics and consumer groups created by M6-M8
#   - empty the sink database
#   - restore the shop database to the seed rows (undo db-insert/update/delete and batch runs)
# The next `make connector` takes a fresh snapshot of the seed data.
# Keeps shop.app.clickstream (your M3/M4 data) and the M11 Kafka users/ACLs (scripts/kafka-security.sh).
set -euo pipefail
cd "$(dirname "$0")/.." || exit 1

echo "== stopping app containers"
# (xargs instead of mapfile: macOS ships bash 3.2, which has no mapfile)
# ...but not the M15 lag exporter (same image): stopping it would make LagExporterDown fire.
docker ps --filter ancestor="${MAVEN_IMAGE:-maven:3.9.16-eclipse-temurin-21}" --format '{{.ID}} {{.Names}}' \
  | awk '$2 != "shop-lag-exporter" {print $1}' | xargs -r docker stop -t 10 >/dev/null

echo "== connectors + CDC topics"
scripts/connector.sh reset
CONNECTOR=avro scripts/connector.sh reset
CONNECTOR=outbox scripts/connector.sh reset

echo "== schema registry (M12): shop.avro.* schemas and compatibility rules"
if curl -fs http://localhost:8081/apis/registry/v3/system/info >/dev/null 2>&1; then
  scripts/registry.sh reset
fi

echo "== app topics and consumer groups"
for t in shop.app.notifications shop.app.batch-completed shop.dlq; do
  scripts/kafka.sh topics --delete --if-exists --topic "$t" && echo "deleted topic $t"
done
groups=$(scripts/kafka.sh consumer-groups --list 2>/dev/null \
  | grep -E '^(projector|notifier|email-sender|sms-sender|cdc-print-|wait-batch-|m4-|m8-|m9-|e2e-|console-consumer-)' || true)
for g in $groups; do
  scripts/kafka.sh consumer-groups --delete --group "$g" >/dev/null 2>&1 && echo "deleted group $g"
done

echo "== sink"
make -s sink-reset

echo "== shop seed data"
scripts/db.sh -e "
DELETE FROM outbox_events;
DELETE FROM invoices    WHERE batch_id IS NOT NULL OR order_id >= 1005;
DELETE FROM batch_runs;
DELETE FROM order_items WHERE order_id >= 1005;
DELETE FROM orders      WHERE id >= 1005;
DELETE FROM customers   WHERE id >= 6;
INSERT IGNORE INTO customers (id, email, full_name, phone, password_hash, marketing_opt_in)
  VALUES (5, 'elena@example.com', 'Elena Rossi', NULL, 'demo-hash-5', TRUE);
-- Restore seed VALUES too, not just seed rows (experiments update existing orders and stock).
UPDATE orders SET status = ELT(FIELD(id, 1001, 1002, 1003, 1004), 'PAID', 'PLACED', 'SHIPPED', 'DELIVERED'),
                  total_amount = ELT(FIELD(id, 1001, 1002, 1003, 1004), 119.49, 249.00, 168.95, 29.50)
  WHERE id IN (1001, 1002, 1003, 1004);
UPDATE products SET price = ELT(id, 89.99, 29.50, 249.00, 39.95, 129.00, 9.99),
                    stock = ELT(id, 50, 120, 15, 80, 30, 0) WHERE id BETWEEN 1 AND 6;
UPDATE customers SET phone = ELT(id, '+15550000001', NULL, '+15550000003', '+15550000004', NULL) WHERE id BETWEEN 1 AND 5;
SELECT (SELECT COUNT(*) FROM customers) AS customers, (SELECT COUNT(*) FROM orders) AS orders,
       (SELECT COUNT(*) FROM order_items) AS items, (SELECT COUNT(*) FROM invoices) AS invoices;"
echo "== lab reset done (next: make connector)"
