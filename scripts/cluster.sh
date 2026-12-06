#!/usr/bin/env bash
# M13: manage and inspect the 3-node cluster (docker-compose.cluster.yml).
#   scripts/cluster.sh up                 start 3 nodes, wait until healthy
#   scripts/cluster.sh status             KRaft quorum (who is the active controller) + brokers
#   scripts/cluster.sh describe <topic>   leader / replicas / ISR per partition
#   scripts/cluster.sh kafka <tool> ...   any kafka-<tool>.sh against the cluster (from a running node)
#   scripts/cluster.sh stop|kill|start <n>  stop gracefully, kill -9, or start node n (1-3)
#   scripts/cluster.sh app <command> ...  run the Java app against the cluster (scripts/app.sh on its network)
#   scripts/cluster.sh down | clean       stop (keep data) | stop and DELETE the cluster's volumes
set -euo pipefail
cd "$(dirname "$0")/.." || exit 1
# -p beats both `name:` in the file AND COMPOSE_PROJECT_NAME from .env (which would otherwise
# put the cluster into the MAIN project: same network, and `make clean --remove-orphans` would delete it).
DC=(docker compose -p shopstream-cluster -f docker-compose.cluster.yml)
BOOTSTRAP=kafka-1:19092,kafka-2:19092,kafka-3:19092

# Run CLI tools from whichever node is up: the tools are inside the broker containers.
any_node() {
  for n in 1 2 3; do
    if [ "$(docker inspect -f '{{.State.Running}}' "shop-c-kafka-$n" 2>/dev/null)" = true ]; then echo "shop-c-kafka-$n"; return; fi
  done
  echo "no cluster node is running (scripts/cluster.sh up)" >&2; exit 1
}
kafka() {
  local tool=$1; shift
  docker exec -i "$(any_node)" /opt/kafka/bin/kafka-"$tool".sh --bootstrap-server "$BOOTSTRAP" "$@"
}
node_arg() { [[ ${1:-} =~ ^[123]$ ]] || { echo "node must be 1, 2 or 3" >&2; exit 2; }; }

case "${1:-}" in
  up)    "${DC[@]}" up -d --wait --wait-timeout 300 && "$0" status ;;
  down)  "${DC[@]}" down ;;
  clean) "${DC[@]}" down -v --remove-orphans ;;
  status)
    echo "== KRaft controller quorum"
    kafka metadata-quorum describe --status 2>/dev/null | grep -E "^(LeaderId|LeaderEpoch|HighWatermark|CurrentVoters)" || true
    echo "== nodes"
    for n in 1 2 3; do
      printf '  kafka-%s: %s\n' "$n" "$(docker inspect -f '{{.State.Status}}' "shop-c-kafka-$n" 2>/dev/null || echo absent)"
    done ;;
  describe)
    kafka topics --describe --topic "${2:?topic}" 2>/dev/null \
      | awk '/Partition:/ {for (i=1;i<=NF;i++) {if ($i=="Partition:") p=$(i+1); if ($i=="Leader:") l=$(i+1); if ($i=="Replicas:") r=$(i+1); if ($i=="Isr:") s=$(i+1)}
             printf "  p%-2s leader=%-5s replicas=%-7s isr=%s\n", p, l, r, s}' ;;
  kafka) shift; kafka "$@" ;;
  stop)  node_arg "${2:-}"; docker stop "shop-c-kafka-$2" >/dev/null && echo "kafka-$2 stopped (graceful: hands off leadership first)" ;;
  kill)  node_arg "${2:-}"; docker kill "shop-c-kafka-$2" >/dev/null && echo "kafka-$2 KILLED (kill -9: no handoff)" ;;
  start) node_arg "${2:-}"; docker start "shop-c-kafka-$2" >/dev/null && echo "kafka-$2 started" ;;
  app)   shift; APP_NETWORK=shopstream-cluster_default APP_BOOTSTRAP="$BOOTSTRAP" exec scripts/app.sh "$@" ;;
  *)     sed -n '2,10p' "$0"; exit 1 ;;
esac
