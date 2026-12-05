#!/usr/bin/env bash
# CAPSTONE (M10): follow ONE order through the whole pipeline and print the evidence at every hop.
#
#   MySQL change  ->  binlog (file:pos, GTID)  ->  Debezium  ->  Kafka record (topic p@offset, op, source.gtid)
#                 ->  Java projector (its log line)  ->  sink read model (the row)
#
# Uses its own order id (9001, customer 3) so it doesn't disturb other data, and can be re-run.
# Needs: the stack up (make up), the jar built (make app-build). Registers the connector if missing.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
set -a
# .env is a local runtime file (gitignored), not code to lint.
# shellcheck source=/dev/null
[ -f .env ] && . ./.env
set +a

ORDER=9001
hr()   { printf '\n%s\n' "================================================================================"; }
say()  { printf '%s\n' "$*"; }
root() { docker exec -i shop-mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -N -B shop' <<<"$1"; }
sink() { docker exec -i -e MYSQL_PWD="$MYSQL_APP_PASSWORD" shop-mysql mysql -u"$MYSQL_APP_USER" -N -B sink -e "$1"; }
count() { scripts/kafka.sh get-offsets --topic shop.cdc.shop.orders 2>/dev/null | awk -F: '{s+=$3} END {print s+0}'; }

# All Kafka records for our order key, oldest first: "p@offset<TAB>value-or-null"
records_for_order() {
  scripts/kafka.sh console-consumer --topic shop.cdc.shop.orders --from-beginning --timeout-ms 4000 \
    --formatter-property print.partition=true --formatter-property print.offset=true \
    --formatter-property print.key=true --formatter-property key.separator=$'\t' \
    --formatter-property null.literal=null 2>/dev/null \
  | awk -F'\t' -v id="\"id\":$ORDER}" 'index($3, id) {sub("Partition:","p",$1); sub("Offset:","@",$2); print $1 $2 "\t" $4}'
}

evidence() {  # evidence "<label>" "<sql>"
  local label=$1 sql=$2 before after
  hr; say "### $label"
  say "MySQL> $sql"
  before=$(count)
  root "$sql"
  say "  1. binlog    : $(root "SHOW BINARY LOG STATUS" | awk '{print $1":"$2}')   last GTID: $(root "SELECT @@gtid_executed" | tr -d '\n' | sed -E 's/.*:[0-9]+-//; s/^/...:/')"
  for _ in $(seq 1 20); do after=$(count); [ "$after" -gt "$before" ] && break; sleep 1; done
  sleep 1
  say "  2. Kafka     : shop.cdc.shop.orders gained $(( $(count) - before )) record(s):"
  records_for_order | tail -n $(( $(count) - before )) | while IFS=$'\t' read -r pos val; do
    if [ "$val" = null ]; then
      say "                 $pos  TOMBSTONE (null value, same key: lets compaction drop order $ORDER)"
    else
      jq -r --arg pos "$pos" '.payload as $e | "                 \($pos)  op=\($e.op)  status: \($e.before.status // "-") -> \($e.after.status // "-")  source.gtid=...:\($e.source.gtid | split(":") | last)  \($e.source.file):\($e.source.pos)"' <<<"$val"
    fi
  done
  say "  3. consumer  : projector (one-shot) log for order $ORDER:"
  scripts/app.sh project --idle-exit-ms 3000 2>&1 | grep -E "order $ORDER|idle for" | sed -E 's/^[0-9:.]+ [A-Z]+ +\[[^]]*\] +/                 /' | cut -c1-150
  say "  4. sink      : $(sink "SELECT CONCAT('order_state{status=', status, ', deleted=', deleted, ', source_version=', source_version, '}') FROM order_state WHERE order_id=$ORDER" || true)"
}

hr; say "CAPSTONE: one order, end to end, with evidence at every hop"
make -s ready >/dev/null || { echo "stack not ready: run make up"; exit 1; }
[ -f app/target/shopstream-app.jar ] || { echo "no jar: run make app-build"; exit 1; }
curl -fs localhost:8083/connectors/shop-mysql >/dev/null 2>&1 || scripts/connector.sh register >/dev/null
make -s notifications-topic batch-topic dlq-topic >/dev/null 2>&1
root "DELETE FROM orders WHERE id = $ORDER;" >/dev/null
say "Catching the projector up first (so the steps below show only our changes) ..."
scripts/app.sh project --idle-exit-ms 3000 >/dev/null 2>&1

evidence "INSERT (expect op=c, before=null)" \
  "INSERT INTO orders (id, customer_id, status, total_amount) VALUES ($ORDER, 3, 'PLACED', 99.90);"
evidence "UPDATE (expect op=u with before AND after)" \
  "UPDATE orders SET status = 'PAID' WHERE id = $ORDER;"
evidence "DELETE (expect op=d with before only, then a tombstone)" \
  "DELETE FROM orders WHERE id = $ORDER;"

hr
say "Every change above is traceable by its GTID: MySQL binlog -> the Kafka record's source.gtid -> the"
say "projector's dedupe id (binlog file:pos:row) -> the sink row's source_version."
