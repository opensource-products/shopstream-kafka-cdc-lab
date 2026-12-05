#!/usr/bin/env bash
# Milestone 1: check that everything the lab needs is present.
# Only Docker is required on the host; Java runs inside a pinned Maven image.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1

fail=0
ok()   { printf '  [ OK ] %s\n' "$*"; }
bad()  { printf '  [FAIL] %s\n' "$*"; fail=1; }
warn() { printf '  [WARN] %s\n' "$*"; }

# Read MAVEN_IMAGE from .env, else .env.example, else the pinned default.
MAVEN_IMAGE=""
for f in .env .env.example; do
  [ -f "$f" ] && MAVEN_IMAGE=$(grep -E '^MAVEN_IMAGE=' "$f" | cut -d= -f2- | tr -d ' ') && [ -n "$MAVEN_IMAGE" ] && break
done
MAVEN_IMAGE=${MAVEN_IMAGE:-maven:3.9.16-eclipse-temurin-21}

echo "== Host tools =="
if command -v docker >/dev/null; then ok "docker CLI: $(docker --version)"; else bad "docker CLI not found"; fi

if docker compose version >/dev/null 2>&1; then
  ok "compose: $(docker compose version --short)"
else
  bad "'docker compose' (v2 plugin) not available"
fi

if server=$(docker info --format '{{.ServerVersion}}' 2>/dev/null); then
  ok "docker engine running: $server"
  mem=$(docker info --format '{{.MemTotal}}')
  mem_gb=$((mem / 1024 / 1024 / 1024))
  if [ "$mem_gb" -ge 6 ]; then ok "docker memory: ~${mem_gb} GiB (lab needs ~4 GiB)"
  else warn "docker memory: ~${mem_gb} GiB; give Docker at least 6 GiB"; fi
else
  bad "docker engine not reachable (is Docker Desktop running?)"
fi

if [ -f .env ]; then ok ".env present"; else warn ".env missing: run 'cp .env.example .env'"; fi

echo "== Java toolchain (inside Docker) =="
echo "  pulling/using $MAVEN_IMAGE (first run downloads ~250 MB)..."
docker image inspect "$MAVEN_IMAGE" >/dev/null 2>&1 || docker pull -q "$MAVEN_IMAGE" >/dev/null
if out=$(docker run --rm "$MAVEN_IMAGE" sh -c 'java -version 2>&1 | head -1; mvn -v | head -1' 2>&1); then
  while IFS= read -r line; do ok "$line"; done <<<"$out"
else
  bad "could not run $MAVEN_IMAGE"; echo "$out" | tail -5
fi

echo
if [ $fail -eq 0 ]; then echo "RESULT: all required tools present."; else echo "RESULT: fix the [FAIL] lines above."; fi
exit $fail
