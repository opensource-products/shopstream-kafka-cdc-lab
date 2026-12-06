#!/usr/bin/env bash
# M13 INTEGRATION TEST for the 3-node cluster: replication, failover, min.insync.replicas, controller quorum.
#   make cluster-test     (needs: the jar, make app-build; starts the cluster itself, wipes it at the end)
# Used by CI (job "cluster"). Exit code 0 = all assertions passed.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
C=scripts/cluster.sh
passed=0; failed=0
step()   { printf '\n### %s\n' "$*"; }
expect() { if [ "$2" = "$3" ]; then passed=$((passed + 1)); printf '  PASS  %s = %s\n' "$1" "$2"
           else failed=$((failed + 1)); printf '  FAIL  %s: expected [%s] got [%s]\n' "$1" "$3" "$2"; fi; }
contains() { if grep -qF -- "$3" <<<"$2"; then passed=$((passed + 1)); printf '  PASS  %s\n' "$1"
             else failed=$((failed + 1)); printf '  FAIL  %s: output lacks [%s]\n' "$1" "$3"; echo "$2" | tail -4 | sed 's/^/        /'; fi; }
leader_of() { $C describe "$1" | awk -v p="p$2" '$1 == p {sub("leader=", "", $2); print $2}'; }
controller() { $C kafka metadata-quorum describe --status 2>/dev/null | awk '/^LeaderId/ {print $2}'; }
mkdir -p out

step "0. fresh 3-node cluster"
$C clean >/dev/null 2>&1 || true
$C up >/dev/null
expect "voters in the KRaft quorum" "$($C kafka metadata-quorum describe --status 2>/dev/null | grep -o '"id":' | wc -l | tr -d ' ')" 3

step "1. replicated topic: RF 3, min.insync.replicas 2"
$C kafka topics --create --topic ha.test --partitions 6 --config min.insync.replicas=2 >/dev/null 2>&1
expect "partitions with 3 in-sync replicas" "$($C describe ha.test | grep -cE 'isr=[123],[123],[123]$')" 6
expect "leaders spread over all brokers" "$($C describe ha.test | grep -oE 'leader=[0-9]' | sort -u | wc -l | tr -d ' ')" 3

step "2. kill a leader mid-stream: acks=all producer loses nothing"
victim=$(leader_of ha.test 0)
( $C app produce-clicks --topic ha.test --count 200 --delay-ms 50 > out/ci-cluster-prod.log 2>&1 ) &
sleep 5
$C kill "$victim" >/dev/null
wait
contains "producer: all acknowledged" "$(cat out/ci-cluster-prod.log)" "failures: 0"
for _ in $(seq 1 20); do $C describe ha.test | grep -q "leader=$victim " || break; sleep 2; done
expect "no partition still led by the killed broker" "$($C describe ha.test | grep -c "leader=$victim ")" 0
$C app consume-clicks --topic ha.test --group ci-cluster --idle-exit-ms 4000 >/dev/null 2>&1
out=$($C app check-clicks --topic ha.test --group ci-cluster)
contains "consumer read everything, nothing missing" "$out" "RESULT: no data loss"
expect "records in the topic" "$($C kafka get-offsets --topic ha.test 2>/dev/null | awk -F: '{s+=$3} END {print s}')" 200

step "3. min.insync.replicas: acks=all refuses, acks=1 accepts (one broker still down)"
$C kafka topics --create --topic ha.strict --partitions 1 --config min.insync.replicas=3 >/dev/null 2>&1
out=$($C app produce-clicks --topic ha.strict --count 1 --acks all 2>&1)
contains "acks=all fails when ISR < min.insync.replicas" "$out" "failures: 1"
out=$($C app produce-clicks --topic ha.strict --count 1 --acks 1 2>&1)
contains "acks=1 succeeds (less durable)" "$out" "failures: 0"

step "4. the broker returns, catches up, rejoins the ISR"
$C start "$victim" >/dev/null
for _ in $(seq 1 45); do [ "$($C describe ha.test | grep -cE 'isr=[123],[123],[123]$')" -eq 6 ] && break; sleep 2; done
expect "partitions back to 3 in-sync replicas" "$($C describe ha.test | grep -cE 'isr=[123],[123],[123]$')" 6

step "5. kill the active controller: the quorum elects another"
old=$(controller)
$C kill "$old" >/dev/null
new=""
for _ in $(seq 1 30); do new=$(controller); [ -n "$new" ] && [ "$new" != "$old" ] && [ "$new" != "-1" ] && break; sleep 2; done
expect "a different node became controller" "$([ -n "$new" ] && [ "$new" != "$old" ] && echo yes)" yes
$C kafka topics --create --topic ha.after --partitions 1 >/dev/null 2>&1
expect "metadata still changes (topic created)" "$($C kafka topics --list 2>/dev/null | grep -c '^ha.after$')" 1

step "cleanup"
$C clean >/dev/null 2>&1
printf '\n==== %d passed, %d failed ====\n' "$passed" "$failed"
[ "$failed" -eq 0 ]
