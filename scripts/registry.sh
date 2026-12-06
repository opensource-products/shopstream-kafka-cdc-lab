#!/usr/bin/env bash
# M12: inspect and govern the Apicurio schema registry (REST v3 at localhost:8081).
#   scripts/registry.sh list                          every artifact (schema) and its latest version
#   scripts/registry.sh versions <artifact>           version history, e.g. shop.avro.shop.orders.Value
#   scripts/registry.sh fields <artifact> [version]   field names + types of a version (default latest)
#   scripts/registry.sh rule-global <LEVEL|delete>    default compatibility for ALL artifacts
#   scripts/registry.sh rule <artifact> <LEVEL|delete>  per-artifact override
#   scripts/registry.sh rules                         show global rule + artifact rules
#   scripts/registry.sh reset                         delete all shop.avro.* artifacts and all rules
# LEVEL: NONE | BACKWARD | BACKWARD_TRANSITIVE | FORWARD | FORWARD_TRANSITIVE | FULL | FULL_TRANSITIVE
set -euo pipefail
R=${REGISTRY_URL:-http://localhost:8081/apis/registry/v3}
G=default
need() { command -v "$1" >/dev/null || { echo "need '$1' on PATH" >&2; exit 1; }; }
need curl; need jq

level_ok() { [[ $1 =~ ^(NONE|BACKWARD|BACKWARD_TRANSITIVE|FORWARD|FORWARD_TRANSITIVE|FULL|FULL_TRANSITIVE)$ ]]; }
artifacts() { curl -fsS "$R/search/artifacts?limit=200" | jq -r '.artifacts[].artifactId' | sort; }
set_rule() {  # set_rule <url-prefix> <LEVEL|delete>
  local base=$1 level=$2
  if [ "$level" = delete ]; then
    curl -fsS -X DELETE "$base/rules/COMPATIBILITY" >/dev/null && echo "rule deleted"; return
  fi
  level_ok "$level" || { echo "bad level '$level'" >&2; exit 2; }
  # Create the rule, or update it if it already exists.
  if ! curl -fsS -X POST -H 'Content-Type: application/json' \
       -d "{\"ruleType\":\"COMPATIBILITY\",\"config\":\"$level\"}" "$base/rules" >/dev/null 2>&1; then
    curl -fsS -X PUT -H 'Content-Type: application/json' \
       -d "{\"ruleType\":\"COMPATIBILITY\",\"config\":\"$level\"}" "$base/rules/COMPATIBILITY" >/dev/null
  fi
  echo "COMPATIBILITY = $level"
}

case "${1:-}" in
  list)
    for a in $(artifacts); do
      printf '%-45s latest v%s\n' "$a" "$(curl -fsS "$R/groups/$G/artifacts/$a/versions?order=desc&limit=1" | jq -r '.versions[0].version')"
    done ;;
  versions)
    curl -fsS "$R/groups/$G/artifacts/${2:?artifact}/versions" | jq -r '.versions[] | "v\(.version)  globalId=\(.globalId)  created=\(.createdOn)"' ;;
  fields)
    v=${3:-branch=latest}
    curl -fsS "$R/groups/$G/artifacts/${2:?artifact}/versions/$v/content" \
      | jq -r '.fields[] | "\(.name): \(.type | if type == "array" then map(if type == "object" then (.name // .type) else . end) | join("|") elif type == "object" then (.name // .type) else . end)"' ;;
  rule-global) set_rule "$R/admin" "${2:?LEVEL|delete}" ;;
  rule)        set_rule "$R/groups/$G/artifacts/${2:?artifact}" "${3:?LEVEL|delete}" ;;
  rules)
    echo "global: $(curl -fsS "$R/admin/rules/COMPATIBILITY" 2>/dev/null | jq -r '.config' || echo none)"
    for a in $(artifacts); do
      r=$(curl -fsS "$R/groups/$G/artifacts/$a/rules/COMPATIBILITY" 2>/dev/null | jq -r '.config' || true)
      [ -n "$r" ] && echo "$a: $r"
    done; true ;;
  reset)
    curl -fsS -X DELETE "$R/admin/rules" >/dev/null 2>&1 || true
    for a in $(artifacts | grep -E '^(shop\.avro\.|io\.debezium\.|event\.block)' || true); do
      curl -fsS -X DELETE "$R/groups/$G/artifacts/$a" >/dev/null && echo "deleted $a"
    done ;;
  *) sed -n '2,10p' "$0"; exit 1 ;;
esac
