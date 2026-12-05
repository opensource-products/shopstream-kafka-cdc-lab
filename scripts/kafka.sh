#!/usr/bin/env bash
# Run a Kafka CLI tool INSIDE the broker container, already pointed at the cluster.
#   scripts/kafka.sh topics --list
#   scripts/kafka.sh console-consumer --topic shop.app.clickstream --from-beginning
# = docker exec shop-kafka /opt/kafka/bin/kafka-<tool>.sh --bootstrap-server kafka:29092 <args>
#
# Why inside the container? You have no local Kafka install, and the tools there are
# exactly the broker's version (4.3.2). They connect via the INTERNAL listener kafka:29092.
# stdin is passed through (-i), so you can pipe files into console-producer.
set -euo pipefail
[ $# -ge 1 ] || { sed -n '2,4p' "$0"; exit 1; }
tool=$1; shift
tty=(); [ -t 0 ] && [ -t 1 ] && tty=(-t)   # interactive terminal -> allocate a TTY (Ctrl-C works)
exec docker exec -i "${tty[@]}" shop-kafka /opt/kafka/bin/kafka-"$tool".sh --bootstrap-server kafka:29092 "$@"
