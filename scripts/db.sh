#!/usr/bin/env bash
# Run SQL against the shop database as the app user (demo credentials from .env).
#   scripts/db.sh sql/changes/01-insert.sql        run a file
#   scripts/db.sh -e "SELECT * FROM orders"         run a statement
#   scripts/db.sh                                   interactive mysql shell
# The password is passed via MYSQL_PWD inside the container, so it isn't on any command line.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a
# .env is a local runtime file (gitignored), not code to lint.
# shellcheck source=/dev/null
[ -f .env ] && . ./.env
set +a
DB=${DB:-shop}   # DB=sink scripts/db.sh -e "..." queries the downstream database
args=(docker exec -i -e MYSQL_PWD="$MYSQL_APP_PASSWORD" shop-mysql mysql -u"$MYSQL_APP_USER" --table "$DB")
if [ $# -eq 0 ]; then
  exec docker exec -it -e MYSQL_PWD="$MYSQL_APP_PASSWORD" shop-mysql mysql -u"$MYSQL_APP_USER" "$DB"
elif [ "$1" = -e ]; then
  shift; exec "${args[@]}" -e "$*"
else
  [ -f "$1" ] || { echo "no such file: $1" >&2; exit 1; }
  echo "-- running $1"
  exec "${args[@]}" < "$1"
fi
