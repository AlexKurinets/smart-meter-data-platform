#!/usr/bin/env bash
# Run the test suite inside the app image against a throwaway Postgres 17 on port 5633.
set -euo pipefail
cd "$(dirname "$0")/.."
docker ps -a --format '{{.Names}}' | grep -q '^meters-testdb$' \
  || docker run -d --name meters-testdb -e POSTGRES_PASSWORD=postgres -p 5633:5432 postgres:17 >/dev/null
src="$(pwd -W 2>/dev/null || pwd)"
MSYS_NO_PATHCONV=1 docker run --rm -v "$src/src:/app/src" -v "$src/tests:/app/tests" -e PYTHONPATH=/app/src \
  -e TEST_DATABASE_URL=postgresql://postgres:postgres@host.docker.internal:5633/postgres \
  --add-host host.docker.internal:host-gateway meterplat:dev python -m pytest -p no:cacheprovider "$@"
