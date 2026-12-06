#!/usr/bin/env bash
# END-TO-END INTEGRATION TEST of the whole lab against the real Docker stack.
# It proves, with assertions, that a MySQL insert/update/delete reaches Kafka via Debezium and that
# every Java consumer processed it correctly, including idempotent replay and the batch handoff.
#
#   make e2e          (stack must be up: make up; jar must be built: make app-build)
#
# It RESETS the lab first (scripts/lab-reset.sh) and again at the end, so it's repeatable.
# Exit code 0 = all assertions passed. Used by CI (.github/workflows/ci.yml, job "integration").
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
set -a
# .env is a local runtime file (gitignored), not code to lint.
# shellcheck source=/dev/null
[ -f .env ] && . ./.env
set +a

passed=0; failed=0
step()   { printf '\n### %s\n' "$*"; }
expect() {  # expect "description" "actual" "expected"
  if [ "$2" = "$3" ]; then passed=$((passed + 1)); printf '  PASS  %s = %s\n' "$1" "$2"
  else failed=$((failed + 1)); printf '  FAIL  %s: expected [%s] got [%s]\n' "$1" "$3" "$2"; fi
}
contains() {  # contains "description" "haystack" "needle"
  if grep -qF -- "$3" <<<"$2"; then passed=$((passed + 1)); printf '  PASS  %s\n' "$1"
  else failed=$((failed + 1)); printf '  FAIL  %s: output lacks [%s]\n' "$1" "$3"; echo "$2" | tail -5 | sed 's/^/        /'; fi
}
sink() { docker exec -i -e MYSQL_PWD="$MYSQL_APP_PASSWORD" shop-mysql mysql -u"$MYSQL_APP_USER" -N -B sink -e "$1"; }
topic_count() { scripts/kafka.sh get-offsets --topic "$1" 2>/dev/null | awk -F: '{s+=$3} END {print s+0}'; }
wait_count() {  # wait_count topic expected  (CDC is asynchronous: poll up to 60 s)
  local n=0
  for _ in $(seq 1 30); do n=$(topic_count "$1"); [ "$n" -ge "$2" ] && break; sleep 2; done
  echo "$n"
}
app() { scripts/app.sh "$@" 2>&1; }

step "0. reset lab, register connector, create app topics"
scripts/lab-reset.sh >/dev/null
scripts/connector.sh register | tail -1
make -s notifications-topic batch-topic dlq-topic >/dev/null 2>&1

step "1. Debezium snapshot reaches Kafka (op=r for every seed row)"
expect "customers snapshot records"   "$(wait_count shop.cdc.shop.customers 5)"   5
expect "products snapshot records"    "$(wait_count shop.cdc.shop.products 6)"    6
expect "orders snapshot records"      "$(wait_count shop.cdc.shop.orders 4)"      4
expect "order_items snapshot records" "$(wait_count shop.cdc.shop.order_items 6)" 6
expect "invoices snapshot records"    "$(wait_count shop.cdc.shop.invoices 2)"    2
out=$(scripts/kafka.sh console-consumer --topic shop.cdc.shop.customers --from-beginning --max-messages 5 2>/dev/null \
  | jq -r '.payload.after | has("password_hash")' | sort -u)
expect "password_hash excluded from CDC" "$out" "false"

step "2. Java parser handles every CDC record"
out=$(app cdc-print --idle-exit-ms 3000)
contains "cdc-print parsed all 23 snapshot records" "$out" "changes=23 tombstones=0 invalid=0"

step "3. projector builds the read model from the snapshot"
out=$(app project --idle-exit-ms 3000)
contains "projector applied 11 snapshot rows (5 customers, 4 orders, 2 invoices)" "$out" "applied=11 duplicates=0"
expect "customer 1 summary" "$(sink "SELECT CONCAT(order_count,'/',lifetime_value) FROM customer_order_summary WHERE customer_id=1")" "2/148.99"
expect "contacts projected" "$(sink "SELECT COUNT(*) FROM customer_contacts")" 5

step "4. notifier ignores snapshot rows"
out=$(app notify --idle-exit-ms 3000)
contains "no notifications for snapshot" "$out" "published=0 skipped=4"

step "5. MySQL insert / update / delete flow through CDC to the read model"
scripts/db.sh sql/changes/01-insert.sql >/dev/null
scripts/db.sh sql/changes/02-update.sql >/dev/null
scripts/db.sh sql/changes/03-delete.sql >/dev/null
expect "orders topic has c + 2 u events" "$(wait_count shop.cdc.shop.orders 7)" 7
out=$(app project --idle-exit-ms 3000)
contains "projector applied the streamed changes, nothing stale" "$out" "duplicates=0 stale=0"
expect "order 1005 state"      "$(sink "SELECT status FROM order_state WHERE order_id=1005")" "SHIPPED"
expect "customer 6 summary"    "$(sink "SELECT CONCAT(order_count,'/',lifetime_value) FROM customer_order_summary WHERE customer_id=6")" "1/338.99"
expect "customer 5 deleted"    "$(sink "SELECT deleted FROM customer_contacts WHERE customer_id=5")" 1
expect "customer 6 phone"      "$(sink "SELECT phone FROM customer_contacts WHERE customer_id=6")" "+15550000006"

step "6. CDC -> domain events -> two independent consumer groups"
out=$(app notify --idle-exit-ms 3000)
contains "notifier published PLACED, PAID, SHIPPED" "$out" "published=3"
out=$(app send --channel email --idle-exit-ms 3000)
contains "email sender sent 3" "$out" "sent=3 duplicates=0"
out=$(app send --channel sms --idle-exit-ms 3000)
contains "sms sender sent 1 (SHIPPED only)" "$out" "sent=1 duplicates=0 skipped=2"

step "7. replay from offset 0 is idempotent"
before=$(sink "SELECT COUNT(*) FROM processed_events")
scripts/kafka.sh consumer-groups --group projector --all-topics --reset-offsets --to-earliest --execute >/dev/null 2>&1
scripts/kafka.sh consumer-groups --group email-sender --all-topics --reset-offsets --to-earliest --execute >/dev/null 2>&1
out=$(app project --idle-exit-ms 3000)
contains "projector replay applied nothing" "$out" "applied=0"
expect "processed_events unchanged by replay" "$(sink "SELECT COUNT(*) FROM processed_events")" "$before"
out=$(app send --channel email --idle-exit-ms 3000)
contains "email replay sent nothing" "$out" "sent=0 duplicates=3"
expect "notifications_sent rows" "$(sink "SELECT COUNT(*) FROM notifications_sent")" 4

step "8. completion signal and handoff (M7)"
scripts/invoice-batch.sh e2e-001 >/dev/null
app project --idle-exit-ms 4000 >/dev/null
out=$(app wait-batch --batch-id e2e-001 --timeout-sec 60); rc=$?
expect "wait-batch exit code" "$rc" 0
contains "wait-batch verified 3/3" "$out" "invoice_ledger has 3/3 invoices"
out=$(app report --batch-id e2e-001)
contains "report total for 1002 + 1003 + 1005" "$out" "3 invoices, total 756.94"
app report --batch-id never-ran >/dev/null; expect "report without handoff exit code" "$?" 3
scripts/db.sh -e "INSERT INTO orders (id, customer_id, status, total_amount) VALUES (1006, 2, 'PLACED', 59.00)" >/dev/null
scripts/invoice-batch.sh e2e-002 --fail >/dev/null
app wait-batch --batch-id e2e-002 --timeout-sec 60 >/dev/null; expect "wait-batch on FAILED batch exit code" "$?" 3

step "9. app-produced (non-CDC) stream: produce, consume with manual commits, verify"
scripts/kafka.sh topics --create --if-not-exists --topic e2e.clickstream --partitions 3 --replication-factor 1 >/dev/null 2>&1
out=$(app produce-clicks --topic e2e.clickstream --count 30)
contains "producer acknowledged 30" "$out" "failures: 0"
app consume-clicks --topic e2e.clickstream --group e2e-clicks-$$ --idle-exit-ms 3000 >/dev/null
out=$(app check-clicks --topic e2e.clickstream --group e2e-clicks-$$)
contains "consumer processed everything, no loss" "$out" "RESULT: no data loss"
scripts/kafka.sh topics --delete --topic e2e.clickstream >/dev/null 2>&1

step "10. poison record -> dead-letter topic, processing continues, replay (M9)"
scripts/inject-bad-record.sh orders >/dev/null
scripts/db.sh -e "UPDATE orders SET status='DELIVERED' WHERE id=1005" >/dev/null
expect "orders topic: 8 earlier + bad record + update" "$(wait_count shop.cdc.shop.orders 10)" 10
out=$(app project --idle-exit-ms 3000)
contains "projector dead-lettered the bad record" "$out" "POISON -> dead-lettered to shop.dlq"
contains "projector kept going after it" "$out" "SHIPPED->DELIVERED"
expect "order 1005 state after the poison record" "$(sink "SELECT status FROM order_state WHERE order_id=1005")" "DELIVERED"
out=$(app dlq-list --group projector)
contains "dlq-list shows source and reason" "$out" "unparseable CDC record: value is not JSON"
app project --replay-dlq >/dev/null; expect "replay of an unfixable record exit code" "$?" 3
out=$(app project --replay-dlq --skip-poison)
contains "replay --skip-poison moves past it" "$out" "skippedPoison=1"

step "11. security: SASL/SCRAM authentication + least-privilege ACLs (M11)"
scripts/kafka-security.sh users >/dev/null
scripts/kafka-security.sh revoke projector >/dev/null 2>&1 || true
KAFKA_USER=projector KAFKA_PASSWORD=wrong-pw scripts/app.sh project --idle-exit-ms 3000 >/dev/null 2>&1
expect "wrong password is rejected (exit code)" "$?" 1
out=$(KAFKA_USER=projector scripts/app.sh project --idle-exit-ms 3000 2>&1)
contains "authenticated but no ACLs: denied" "$out" "TopicAuthorizationException"
scripts/kafka-security.sh grant projector >/dev/null
scripts/db.sh -e "UPDATE orders SET status='DELIVERED' WHERE id=1002" >/dev/null
expect "orders topic has the new update" "$(wait_count shop.cdc.shop.orders 11)" 11
out=$(KAFKA_USER=projector scripts/app.sh project --idle-exit-ms 3000 2>&1)
contains "with ACLs: runs as User:projector" "$out" "as User:projector (SASL/SCRAM)"
contains "with ACLs: applies the change" "$out" "order 1002 PLACED->DELIVERED"
out=$(KAFKA_USER=projector scripts/kafka.sh topics --list 2>&1 | tr '\n' ' ')
expect "projector sees only its topics" "$out" "shop.cdc.shop.customers shop.cdc.shop.invoices shop.cdc.shop.orders shop.dlq "
out=$(KAFKA_USER=projector scripts/kafka.sh console-consumer --topic shop.app.clickstream --group projector --max-messages 1 --timeout-ms 8000 2>&1)
contains "projector may not read clickstream" "$out" "Not authorized"
scripts/kafka-security.sh revoke projector >/dev/null

step "12. schema registry: Avro CDC, registered schemas, compatibility (M12)"
CONNECTOR=avro scripts/connector.sh register | tail -1
expect "Avro orders topic has the current orders" "$(wait_count shop.avro.shop.orders 6)" 6
reg=http://localhost:8081/apis/registry/v3
expect "orders value schema registered" \
  "$(curl -fs "$reg/groups/default/artifacts/shop.avro.shop.orders-value/versions" | jq -r '.versions | length')" 1
out=$(app avro-print --compare shop.cdc.shop.orders)
contains "Java consumer decodes Avro via the registry" "$out" 'op=r'
avro=$(grep -oE '^[0-9]+ records, average value size [0-9]+' <<<"$out" | awk '{print $NF}')
json=$(grep -oE 'compare: .* average value size [0-9]+' <<<"$out" | awk '{print $NF}')
expect "Avro records are smaller than JSON-with-schema" "$([ "${avro:-0}" -gt 0 ] && [ "${avro:-0}" -lt "${json:-0}" ] && echo yes)" yes
scripts/registry.sh rule-global BACKWARD >/dev/null
v1=$(curl -fs "$reg/groups/default/artifacts/shop.avro.shop.orders.Value/versions/1/content")
bad=$(jq -c '(.fields[] | select(.name == "customer_id") | .type) = "string"' <<<"$v1" | jq -Rs .)
out=$(curl -s -X POST -H 'Content-Type: application/json' \
  "$reg/groups/default/artifacts/shop.avro.shop.orders.Value/versions?dryRun=true" \
  -d "{\"content\":{\"content\":$bad,\"contentType\":\"application/json\"}}")
contains "registry rejects an incompatible change (long -> string)" "$out" "Incompatible artifact"

step "13. transactional outbox vs dual write (M14)"
scripts/outbox-setup.sh >/dev/null
CONNECTOR=outbox scripts/connector.sh register | tail -1
out=$(app place-order --customer 3 --amount 42.00)
contains "outbox: order + event in one transaction" "$out" "committed in ONE transaction"
oid=$(grep -oE 'order [0-9]+ PLACED' <<<"$out" | awk '{print $2}')
out=$(app ship-order --order "$oid")
contains "outbox: ship + event in one transaction" "$out" "SHIPPED: status + ORDER_SHIPPED"
expect "router published both events" "$(wait_count shop.events.order 2)" 2
out=$(app events-print)
contains "event carries the eventType header" "$out" "eventType=ORDER_SHIPPED"
expect "outbox rows deleted in the same transaction" "$(docker exec -i -e MYSQL_PWD="$MYSQL_APP_PASSWORD" shop-mysql mysql -u"$MYSQL_APP_USER" -N -B shop -e 'SELECT COUNT(*) FROM outbox_events')" 0
app place-order --amount 10.00 --crash before-commit >/dev/null 2>&1
app outbox-check >/dev/null 2>&1; expect "outbox crash before commit: still consistent (exit)" "$?" 0
app place-order --amount 30.00 --mode dual-write --crash after-db-commit >/dev/null 2>&1
out=$(app outbox-check); rc=$?
expect "dual write crash after DB commit: inconsistent (exit)" "$rc" 1
contains "dual write left an order nobody heard about" "$out" "RESULT: INCONSISTENT"

step "14. lag monitoring: exporter + Prometheus + alert rules (M15)"
# Remember which monitoring services were already running, so cleanup only stops what THIS test started.
exporter_was_up=$(docker ps -q --filter name=shop-lag-exporter | grep -c . || true)
prometheus_was_up=$(docker ps -q --filter name=shop-prometheus | grep -c . || true)
docker compose --profile monitoring up -d --wait lag-exporter prometheus >/dev/null 2>&1
scripts/kafka.sh topics --create --if-not-exists --topic e2e.lag --partitions 1 --replication-factor 1 >/dev/null 2>&1
app produce-clicks --topic e2e.lag --count 5 >/dev/null
app consume-clicks --topic e2e.lag --group e2e-lag --idle-exit-ms 3000 >/dev/null
app produce-clicks --topic e2e.lag --count 10 >/dev/null
prom() { curl -sG localhost:9090/api/v1/query --data-urlencode "query=$1" | jq -r '.data.result[0].value[1] // "none"'; }
for _ in $(seq 1 20); do [ "$(prom 'sum(kafka_consumergroup_lag_messages{group="e2e-lag"})')" = 10 ] && break; sleep 2; done
expect "Prometheus sees 10 messages of lag" "$(prom 'sum(kafka_consumergroup_lag_messages{group="e2e-lag"})')" 10
expect "lag in seconds is measured (> 0)" "$(prom 'max(kafka_consumergroup_lag_seconds{group="e2e-lag"}) > 0' | grep -qv none && echo yes)" yes
expect "alert rules loaded" "$(curl -s localhost:9090/api/v1/rules | jq '[.data.groups[].rules[]] | length')" 4
app consume-clicks --topic e2e.lag --group e2e-lag --idle-exit-ms 3000 >/dev/null
for _ in $(seq 1 20); do [ "$(prom 'sum(kafka_consumergroup_lag_messages{group="e2e-lag"})')" = 0 ] && break; sleep 2; done
expect "lag back to 0 after the consumer catches up" "$(prom 'sum(kafka_consumergroup_lag_messages{group="e2e-lag"})')" 0
scripts/kafka.sh topics --delete --topic e2e.lag >/dev/null 2>&1
if [ "${E2E_KEEP:-}" != 1 ]; then
  [ "$prometheus_was_up" = 0 ] && docker compose --profile monitoring stop prometheus >/dev/null 2>&1
  [ "$exporter_was_up" = 0 ] && docker compose --profile monitoring stop lag-exporter >/dev/null 2>&1
fi

step "cleanup"
if [ "${E2E_KEEP:-}" = 1 ]; then
  echo "E2E_KEEP=1: leaving state for inspection"
else
  scripts/lab-reset.sh >/dev/null
fi

printf '\n==== %d passed, %d failed ====\n' "$passed" "$failed"
[ "$failed" -eq 0 ]
