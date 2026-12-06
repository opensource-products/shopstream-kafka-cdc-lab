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

# M11: KAFKA_USER=projector scripts/kafka.sh ...  runs the tool as that SCRAM user on the SECURE listener,
# so you see exactly what its ACLs allow. (Password: KAFKA_PASSWORD, else the DEMO-ONLY "demo-<user>-pw".)
if [ -n "${KAFKA_USER:-}" ]; then
  [[ $KAFKA_USER =~ ^[A-Za-z0-9._-]+$ ]] || { echo "bad KAFKA_USER" >&2; exit 2; }
  pw="${KAFKA_PASSWORD:-demo-$KAFKA_USER-pw}"
  cfg="/tmp/client-$KAFKA_USER.properties"
  printf 'security.protocol=SASL_PLAINTEXT\nsasl.mechanism=SCRAM-SHA-512\nsasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="%s" password="%s";\n' \
    "$KAFKA_USER" "$pw" | docker exec -i shop-kafka sh -c "cat > $cfg"
  exec docker exec -i "${tty[@]}" shop-kafka /opt/kafka/bin/kafka-"$tool".sh --bootstrap-server kafka:29094 --command-config "$cfg" "$@"
fi
exec docker exec -i "${tty[@]}" shop-kafka /opt/kafka/bin/kafka-"$tool".sh --bootstrap-server kafka:29092 "$@"
