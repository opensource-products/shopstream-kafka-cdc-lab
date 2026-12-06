#!/usr/bin/env bash
# The MySQL checks use single quotes on purpose: $MYSQL_* must expand INSIDE the container.
# shellcheck disable=SC2016
# Milestone 2: prove each service is READY (does real work), not just "started".
# Waits up to TIMEOUT seconds per check. Run from anywhere: `make ready`.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
TIMEOUT=${TIMEOUT:-180}
set -a
# .env is a local runtime file (gitignored), not code to lint.
# shellcheck source=/dev/null
[ -f .env ] && . ./.env
set +a

fail=0
wait_for() {  # wait_for "label" command...
  local label=$1; shift; local start=$SECONDS
  printf '  %-40s' "$label"
  until out=$("$@" 2>&1); do
    # A stopped container will never become ready: fail now instead of waiting TIMEOUT.
    if grep -q "is not running" <<<"$out"; then echo "DOWN"; echo "      $out" | head -1; fail=1; return 1; fi
    if (( SECONDS - start >= TIMEOUT )); then echo "TIMEOUT"; echo "$out" | tail -3 | sed 's/^/      /'; fail=1; return 1; fi
    sleep 2
  done
  echo "READY ($((SECONDS - start))s)  ${out:+$(echo "$out" | head -1)}"
}

echo "== Readiness checks (timeout ${TIMEOUT}s each) =="

wait_for "Kafka broker answers metadata" \
  docker exec shop-kafka sh -c '/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:29092 2>/dev/null | head -1'

wait_for "Kafka KRaft quorum has a leader" \
  docker exec shop-kafka sh -c '/opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka:29092 describe --status 2>/dev/null | grep -E "^LeaderId"'

wait_for "MySQL init done (sink schema exists)" \
  docker exec shop-mysql sh -c 'mysql -h127.0.0.1 -uroot -p"$MYSQL_ROOT_PASSWORD" -N -e "SELECT CONCAT(\"customers=\",COUNT(*)) FROM shop.customers" 2>/dev/null | grep customers='

wait_for "MySQL binlog ROW + GTID on" \
  docker exec shop-mysql sh -c 'mysql -h127.0.0.1 -uroot -p"$MYSQL_ROOT_PASSWORD" -N -e "SELECT CONCAT(\"log_bin=\",@@log_bin,\" format=\",@@binlog_format,\" row_image=\",@@binlog_row_image,\" gtid=\",@@gtid_mode)" 2>/dev/null | grep "log_bin=1 format=ROW row_image=FULL gtid=ON"'

wait_for "MySQL debezium user can log in" \
  docker exec shop-mysql sh -c 'mysql -h127.0.0.1 -u"$MYSQL_DEBEZIUM_USER" -p"$MYSQL_DEBEZIUM_PASSWORD" -N -e "SELECT CONCAT(\"user=\",CURRENT_USER())" 2>/dev/null | grep user='

wait_for "Connect REST + MySQL plugin loaded" \
  sh -c 'curl -fs http://localhost:8083/connector-plugins | grep -o "\"io.debezium.connector.mysql.MySqlConnector\",\"type\":\"source\",\"version\":\"[^\"]*\""'

wait_for "Connect internal topics exist" \
  docker exec shop-kafka sh -c '/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list 2>/dev/null | grep -c "^_connect_" | grep -qx 3 && echo "_connect_configs/_offsets/_statuses"'

wait_for "Schema registry ready (M12)" \
  sh -c 'curl -fs http://localhost:8081/apis/registry/v3/system/info | grep -o "\"version\":\"[^\"]*\""'

# /actuator/health only says the UI process is alive (it stays UP while Kafka is down).
# /api/clusters is the UI's LAST POLLED view of the cluster: measured here, it kept
# saying ONLINE for ~90 s after Kafka stopped. Fine for startup; not a live probe.
wait_for "Kafka UI up, cluster ONLINE (polled)" \
  sh -c 'curl -fs http://localhost:8080/api/clusters | grep -o "\"status\":\"ONLINE\""'

echo
if [ $fail -eq 0 ]; then
  echo "RESULT: stack is ready.  Kafka UI: http://localhost:8080   Connect: http://localhost:8083"
else
  echo "RESULT: not ready. See docs/milestones/M02-docker-stack.md#troubleshooting and run 'make logs'."
fi
exit $fail
