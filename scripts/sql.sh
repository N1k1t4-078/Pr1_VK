#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
exec docker compose exec -T trino trino --server http://localhost:8080 "$@"
