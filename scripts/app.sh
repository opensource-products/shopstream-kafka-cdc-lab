#!/usr/bin/env bash
# Build and run the Java app entirely in Docker (no local JDK needed).
#   scripts/app.sh build                      compile + test + package app/target/shopstream-app.jar
#   scripts/app.sh <command> [--opt value]    run the jar on the compose network
#
# Builds use $MAVEN_IMAGE (Maven 3.9.16 + Temurin 21). Downloaded dependencies are cached in
# the Docker volume "shopstream-m2" so the second build is fast and offline-friendly.
# Runs join the network "<project>_default", so the app reaches Kafka at kafka:29092 (INTERNAL listener).
set -euo pipefail
cd "$(dirname "$0")/.."
set -a
# .env is a local runtime file (gitignored), not code to lint.
# shellcheck source=/dev/null
[ -f .env ] && . ./.env
set +a
MAVEN_IMAGE=${MAVEN_IMAGE:-maven:3.9.16-eclipse-temurin-21}
# APP_NETWORK / APP_BOOTSTRAP let scripts/cluster.sh run the app against the M13 3-node cluster.
NETWORK="${APP_NETWORK:-${COMPOSE_PROJECT_NAME:-shopstream}_default}"
JAR=app/target/shopstream-app.jar

[ $# -ge 1 ] || { sed -n '2,4p' "$0"; exit 1; }

if [ "$1" = build ]; then
  shift
  exec docker run --rm -v "$PWD/app":/src -v shopstream-m2:/root/.m2 -w /src \
    "$MAVEN_IMAGE" mvn -B -q package "$@"
fi

[ -f "$JAR" ] || { echo "No $JAR yet. Run: make app-build" >&2; exit 1; }
mkdir -p out
tty=(); [ -t 0 ] && [ -t 1 ] && tty=(-t)
# INSTANCE=A scripts/app.sh ...  names the process "A" in logs and the container "shop-app-A",
# so you can tell instances apart and stop/kill a specific one (M8).
name=(); [ -n "${INSTANCE:-}" ] && name=(--name "shop-app-$INSTANCE" -e INSTANCE)
# Sink DB (M6+): demo app user from .env. "-e SINK_PASSWORD" with no "=value" makes Docker copy the
# value from this script's environment, so the password never appears in `ps` output.
export SINK_JDBC_URL="jdbc:mysql://mysql:3306/sink" SINK_USER="${MYSQL_APP_USER:-}" SINK_PASSWORD="${MYSQL_APP_PASSWORD:-}"
export SHOP_JDBC_URL="jdbc:mysql://mysql:3306/shop"   # M14: the order service writes orders + outbox events
# M11: KAFKA_USER=projector scripts/app.sh ...  connects to the SECURE listener (kafka:29094) as that SCRAM user.
# Password: KAFKA_PASSWORD, else the lab's DEMO-ONLY default "demo-<user>-pw" (see scripts/kafka-security.sh).
# Passed by env name (-e VAR), so it never appears in `ps` output.
export KAFKA_BOOTSTRAP_SERVERS="${APP_BOOTSTRAP:-kafka:29092}" KAFKA_SASL_USERNAME="" KAFKA_SASL_PASSWORD=""
if [ -n "${KAFKA_USER:-}" ]; then
  export KAFKA_BOOTSTRAP_SERVERS=kafka:29094 KAFKA_SASL_USERNAME="$KAFKA_USER"
  export KAFKA_SASL_PASSWORD="${KAFKA_PASSWORD:-demo-$KAFKA_USER-pw}"
fi
# --init: a tiny init process forwards Ctrl-C/SIGTERM to Java so graceful shutdown works.
exec docker run --rm -i "${tty[@]}" "${name[@]}" --init --network "$NETWORK" \
  -e KAFKA_BOOTSTRAP_SERVERS -e KAFKA_SASL_USERNAME -e KAFKA_SASL_PASSWORD -e OUT_DIR=/out \
  -e SINK_JDBC_URL -e SINK_USER -e SINK_PASSWORD -e SHOP_JDBC_URL \
  -e KAFKA_LOG_LEVEL="${KAFKA_LOG_LEVEL:-WARN}" \
  -v "$PWD/$JAR":/app.jar:ro -v "$PWD/out":/out \
  "$MAVEN_IMAGE" java -jar /app.jar "$@"
