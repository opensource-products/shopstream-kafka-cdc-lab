#!/usr/bin/env bash
# M14: create shop.outbox_events on an EXISTING stack (fresh stacks get it from docker/mysql/init/03b-outbox.sql).
# Idempotent. Runs as MySQL root inside the container (the app user may not create tables).
set -euo pipefail
cd "$(dirname "$0")/.." || exit 1
# shellcheck disable=SC2016  # $MYSQL_ROOT_PASSWORD must expand INSIDE the container
docker exec -i shop-mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot' < docker/mysql/init/03b-outbox.sql
echo "shop.outbox_events ready"
