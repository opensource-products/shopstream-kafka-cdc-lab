#!/usr/bin/env bash
# Manage the Debezium MySQL connector through the Kafka Connect REST API (localhost:8083).
#   scripts/connector.sh register   create or update from connect/shop-mysql-connector.json, wait for RUNNING
#   scripts/connector.sh status     connector + task state (and the error trace if FAILED)
#   scripts/connector.sh config     the stored config (secrets show as ${env:...} placeholders)
#   scripts/connector.sh offsets    the source offset: binlog file/pos + GTID set Debezium has reached
#   scripts/connector.sh restart    restart connector and tasks
#   scripts/connector.sh delete     remove the connector (its offsets stay in _connect_offsets)
#   scripts/connector.sh reset      stop, wipe offsets, delete connector AND its topics (next register = fresh snapshot)
#   CONNECTOR=avro scripts/connector.sh ...   the same for the Avro/schema-registry connector (M12)
#   CONNECTOR=outbox scripts/connector.sh ... the outbox event router connector (M14)
set -euo pipefail
cd "$(dirname "$0")/.."
URL=http://localhost:8083
# Which connector: default = the JSON one (M5). CONNECTOR=avro selects the Avro + schema-registry one (M12).
case "${CONNECTOR:-json}" in
  json) NAME=shop-mysql;      CONFIG=connect/shop-mysql-connector.json;      PREFIX='^shop\.cdc\.' ;;
  avro) NAME=shop-mysql-avro; CONFIG=connect/shop-mysql-avro-connector.json; PREFIX='^shop\.avro\.' ;;
  outbox) NAME=shop-mysql-outbox; CONFIG=connect/shop-mysql-outbox-connector.json; PREFIX='^shop\.(outbox|events)\.' ;;
  *) echo "CONNECTOR must be json, avro or outbox" >&2; exit 2 ;;
esac

need() { command -v "$1" >/dev/null || { echo "need '$1' on PATH" >&2; exit 1; }; }
need curl; need jq

status() { curl -fsS "$URL/connectors/$NAME/status"; }

case "${1:-}" in
  register)
    # PUT /connectors/<name>/config is idempotent: creates the connector or updates it in place.
    jq empty "$CONFIG"   # fail early on invalid JSON
    code=$(curl -s -o /tmp/connector-put.$$ -w '%{http_code}' -X PUT -H 'Content-Type: application/json' \
      --data @"$CONFIG" "$URL/connectors/$NAME/config")
    case $code in
      201) echo "created connector $NAME" ;;
      200) echo "updated connector $NAME" ;;
      *) echo "PUT failed: HTTP $code"; jq . /tmp/connector-put.$$ 2>/dev/null || cat /tmp/connector-put.$$; rm -f /tmp/connector-put.$$; exit 1 ;;
    esac
    rm -f /tmp/connector-put.$$
    printf 'waiting for RUNNING'
    for _ in $(seq 1 30); do
      s=$(status 2>/dev/null || true)
      c=$(jq -r '.connector.state // empty' <<<"$s"); t=$(jq -r '.tasks[0].state // empty' <<<"$s")
      if [ "$c" = RUNNING ] && [ "$t" = RUNNING ]; then echo " ok"; jq -c '{connector:.connector.state, task:.tasks[0].state, worker:.tasks[0].worker_id}' <<<"$s"; exit 0; fi
      if [ "$t" = FAILED ] || [ "$c" = FAILED ]; then echo " FAILED"; jq -r '.tasks[0].trace // .connector.trace' <<<"$s" | head -15; exit 1; fi
      printf '.'; sleep 2
    done
    echo " timeout"; status | jq .; exit 1 ;;
  status)
    s=$(status) || { echo "connector $NAME not found (run: make connector)"; exit 1; }
    jq '{name, connector: .connector.state, tasks: [.tasks[] | {id, state, worker_id}]}' <<<"$s"
    jq -r '.tasks[] | select(.state=="FAILED") | .trace' <<<"$s" | head -20 ;;
  config)
    curl -fsS "$URL/connectors/$NAME/config" | jq . ;;
  offsets)
    # Kafka Connect 3.5+ exposes source offsets over REST (KIP-875).
    curl -fsS "$URL/connectors/$NAME/offsets" | jq . ;;
  restart)
    curl -fsS -X POST "$URL/connectors/$NAME/restart?includeTasks=true&onlyFailed=false" | jq -c . ; sleep 3; "$0" status ;;
  delete)
    curl -fsS -X DELETE "$URL/connectors/$NAME" && echo "deleted $NAME (offsets remain in _connect_offsets)" ;;
  reset)
    # Full reset so the next `register` does a fresh SNAPSHOT:
    # stop -> delete stored offsets (KIP-875) -> delete connector -> delete CDC + schema-history topics.
    # Deleting the connector alone is NOT enough: re-registering the same name resumes from old offsets.
    if curl -fsS "$URL/connectors/$NAME" >/dev/null 2>&1; then
      curl -fsS -X PUT "$URL/connectors/$NAME/stop" >/dev/null && echo "stopped"
      sleep 2
      curl -fsS -X DELETE "$URL/connectors/$NAME/offsets" | jq -r '.message // .'
      curl -fsS -X DELETE "$URL/connectors/$NAME" && echo "deleted connector"
    else
      echo "connector $NAME not registered (nothing to stop)"
    fi
    for t in $(scripts/kafka.sh topics --list 2>/dev/null | tr -d '\r' | grep -E "$PREFIX"); do
      scripts/kafka.sh topics --delete --topic "$t" && echo "deleted topic $t"
    done ;;
  *)
    sed -n '2,12p' "$0"; exit 1 ;;
esac
