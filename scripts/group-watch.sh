#!/usr/bin/env bash
# Watch a consumer group's members, assignment and lag refresh every 2 s (Ctrl-C to stop).
#   scripts/group-watch.sh m8-scale
# Shows: which member (CLIENT-ID = group-<container>) owns which partition, committed offset, lag.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
[ $# -eq 1 ] || { echo "usage: $0 <group>"; exit 1; }
while true; do
  out=$(scripts/kafka.sh consumer-groups --describe --group "$1" 2>&1 | grep -v '^$')
  clear 2>/dev/null || true
  echo "group $1   $(date +%H:%M:%S)   (Ctrl-C to stop)"
  echo "$out" | awk '{printf "%-10s %-22s %-5s %-8s %-8s %-5s %s\n", $1,$2,$3,$4,$5,$6,$9}'
  sleep 2
done
