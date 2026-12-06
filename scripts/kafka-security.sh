#!/usr/bin/env bash
# M11: Kafka users (SASL/SCRAM) and ACLs for the SECURE listener (kafka:29094).
#
#   scripts/kafka-security.sh users            create the lab's SCRAM users (idempotent)
#   scripts/kafka-security.sh grant projector  least-privilege ACLs for one service (projector|notifier|reader)
#   scripts/kafka-security.sh revoke projector remove that service's ACLs
#   scripts/kafka-security.sh acls             list every ACL
#   scripts/kafka-security.sh whoami <user>    show the user's SCRAM credential metadata (never the password)
#
# DEMO-ONLY passwords: "demo-<user>-pw" (override with KAFKA_PASSWORD for one user). Admin operations go
# over the PLAINTEXT listener, where clients are User:ANONYMOUS, a super user in this lab (see M11 doc).
set -euo pipefail
cd "$(dirname "$0")/.." || exit 1
K=scripts/kafka.sh
USERS=(admin projector notifier reader)

acl() { KAFKA_USER='' $K acls "$@"; }

create_user() {
  local u=$1 pw=${KAFKA_PASSWORD:-demo-$1-pw}
  # SCRAM stores a salted hash plus iteration count in the KRaft metadata, never the password itself.
  KAFKA_USER='' $K configs --alter --entity-type users --entity-name "$u" \
    --add-config "SCRAM-SHA-512=[iterations=8192,password=$pw]" >/dev/null
  echo "user $u: SCRAM-SHA-512 credential set"
}

# Each service gets exactly what it uses. Read on a topic implies Describe; consuming in a group
# needs Read on the GROUP as well as on the topics.
grant_args() {
  case $1 in
    projector) cat <<'EOF'
--topic shop.cdc.shop.orders --operation Read
--topic shop.cdc.shop.customers --operation Read
--topic shop.cdc.shop.invoices --operation Read
--group projector --operation Read
--topic shop.dlq --operation Write
--topic shop.dlq --operation Read
--group projector-dlq-replay --operation Read
EOF
    ;;
    notifier) cat <<'EOF'
--topic shop.cdc.shop.orders --operation Read
--group notifier --operation Read
--topic shop.app.notifications --operation Write
--topic shop.dlq --operation Write
EOF
    ;;
    reader) cat <<'EOF'
--topic shop.app.clickstream --operation Read
--group reader- --resource-pattern-type prefixed --operation Read
EOF
    ;;
    *) echo "unknown service '$1' (projector|notifier|reader)" >&2; exit 2 ;;
  esac
}

apply() {  # apply add|remove <service>
  local action=$1 svc=$2 extra=()
  [ "$action" = remove ] && extra=(--force)
  while read -r -a args; do
    [ "${#args[@]}" -eq 0 ] && continue
    acl "--$action" --allow-principal "User:$svc" "${args[@]}" ${extra[@]+"${extra[@]}"} >/dev/null </dev/null   # </dev/null: docker exec -i would eat the loop's stdin; ${x[@]+...}: empty-array-safe on bash 3.2
    echo "  $(printf '%s' "$action" | tr '[:lower:]' '[:upper:]') User:$svc ${args[*]}"   # (no ${x^^}: bash 3.2)
  done < <(grant_args "$svc")
}

case "${1:-}" in
  users)  for u in "${USERS[@]}"; do create_user "$u"; done ;;
  grant)  [ -n "${2:-}" ] || { echo "grant <service>" >&2; exit 2; }; apply add "$2" ;;
  revoke) [ -n "${2:-}" ] || { echo "revoke <service>" >&2; exit 2; }; apply remove "$2" ;;
  acls)   acl --list ;;
  whoami) [ -n "${2:-}" ] || { echo "whoami <user>" >&2; exit 2; }
          KAFKA_USER='' $K configs --describe --entity-type users --entity-name "$2" ;;
  *)      sed -n '2,10p' "$0"; exit 1 ;;
esac
