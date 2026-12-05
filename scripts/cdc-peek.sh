#!/usr/bin/env bash
# Show Debezium change events from a CDC topic, one compact line per record:
#   partition@offset  op  key  before -> after  (source: snapshot, binlog file:pos, gtid)  ts
#
#   scripts/cdc-peek.sh orders              last records of shop.cdc.shop.orders (table name is enough)
#   scripts/cdc-peek.sh orders --all        from the beginning
#   scripts/cdc-peek.sh orders --raw 1      the FULL record (schema + payload) of the first message
#
# Tombstones (null value after a delete) are printed as "TOMBSTONE".
set -euo pipefail
cd "$(dirname "$0")/.."
[ $# -ge 1 ] || { sed -n '2,10p' "$0"; exit 1; }
t=$1; shift
topic=$([[ $t == shop.cdc.* ]] && echo "$t" || echo "shop.cdc.shop.$t")
mode=compact; n=50
case "${1:-}" in
  --all) n=100000 ;;
  --raw) mode=raw; n=${2:-1} ;;
esac

# Reads from the beginning with a throwaway (group-less) consumer, prints key<TAB>value, null for tombstones.
# Partition and offset come first so you can relate records to offsets.
records=$(scripts/kafka.sh console-consumer --topic "$topic" --from-beginning --timeout-ms 4000 \
  --formatter-property print.partition=true --formatter-property print.offset=true \
  --formatter-property print.key=true --formatter-property print.value=true \
  --formatter-property key.separator=$'\t' --formatter-property line.separator=$'\n' \
  --formatter-property null.literal=null 2>/dev/null || true)

[ -n "$records" ] || { echo "no records in $topic (does it exist? scripts/kafka.sh topics --list)"; exit 0; }

if [ $mode = raw ]; then
  head -n "$n" <<<"$records" | while IFS=$'\t' read -r part off key val; do
    echo "=== $part $off"; echo "--- KEY"; jq . <<<"$key"; echo "--- VALUE"; jq . <<<"$val" 2>/dev/null || echo "$val"
  done
  exit 0
fi

tail -n "$n" <<<"$records" | while IFS=$'\t' read -r part off key val; do
  p=${part#Partition:}; o=${off#Offset:}
  k=$(jq -c '.payload // .' <<<"$key" 2>/dev/null || echo "$key")
  if [ "$val" = null ]; then
    printf 'p%s@%-4s %-9s key=%s\n' "$p" "$o" TOMBSTONE "$k"; continue
  fi
  if ! jq -e . >/dev/null 2>&1 <<<"$val"; then   # a poison record must not break the viewer (M9)
    printf 'p%s@%-4s %-9s key=%s value=%.60s\n' "$p" "$o" NOT-JSON "$k" "$val"; continue
  fi
  jq -r --arg p "$p" --arg o "$o" --arg k "$k" '
    (.payload // .) as $e
    | def short: if . == null then "null" else (tojson | if length > 110 then .[0:107] + "..." else . end) end;
    "p\($p)@\($o | tostring | (. + "    ")[0:4]) op=\($e.op)  key=\($k)\n"
    + "    before: \($e.before | short)\n"
    + "    after:  \($e.after | short)\n"
    + "    source: snapshot=\($e.source.snapshot) \($e.source.file):\($e.source.pos) gtid=\($e.source.gtid // "-") table=\($e.source.table)  ts_ms=\($e.ts_ms)"
  ' <<<"$val"
done
