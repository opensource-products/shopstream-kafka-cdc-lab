#!/usr/bin/env bash
# Write the .env file CI needs. The values are THROWAWAY credentials for a short-lived CI runner whose
# containers are destroyed at the end of the job. They are not secrets and match no real system.
# (Locally you create .env from .env.example instead.)
set -euo pipefail
cd "$(dirname "$0")/.." || exit 1
if [ -f .env ] && [ -z "${CI:-}" ]; then
  echo ".env already exists; refusing to overwrite it outside CI" >&2
  exit 1
fi
cat > .env <<'EOF'
COMPOSE_PROJECT_NAME=shopstream
MAVEN_IMAGE=maven:3.9.16-eclipse-temurin-21
MYSQL_ROOT_PASSWORD=ci-only-root
MYSQL_DEBEZIUM_USER=debezium
MYSQL_DEBEZIUM_PASSWORD=ci-only-dbz
MYSQL_APP_USER=shopapp
MYSQL_APP_PASSWORD=ci-only-app
EOF
echo "wrote .env for CI"
