#!/usr/bin/env bash
# Inject a deliberately malformed record into a topic, to exercise dead-letter handling (M9).
#   scripts/inject-bad-record.sh orders          not-JSON value with a valid key, on shop.cdc.shop.orders
#   scripts/inject-bad-record.sh notifications   not-JSON value on shop.app.notifications
#
# In real life this is a bug in a producer, a manual "test" write, or a corrupt message.
# NEVER do this to a production topic: compacted CDC topics would keep it as the "latest" row state.
set -euo pipefail
cd "$(dirname "$0")/.." || exit 1
case "${1:-}" in
  orders)        topic=shop.cdc.shop.orders;   key='{"id":9999}' ;;
  notifications) topic=shop.app.notifications; key='customer-9999' ;;
  *) sed -n '2,4p' "$0"; exit 1 ;;
esac
printf '%s|%s\n' "$key" 'this is not json {{{' \
  | scripts/kafka.sh console-producer --topic "$topic" \
      --reader-property parse.key=true --reader-property 'key.separator=|'
echo "injected a malformed record into $topic (key $key)"
scripts/kafka.sh get-offsets --topic "$topic"
