#!/usr/bin/env bash
# Stop the IceStream Docker stack. Pass --volumes to also delete the MinIO data.
#
#   ./scripts/down.sh            # stop containers (keep the warehouse)
#   ./scripts/down.sh --volumes  # stop + wipe the lakehouse data
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [ "${1:-}" = "--volumes" ]; then
  docker compose down --volumes
  echo "stack stopped; MinIO warehouse wiped."
else
  docker compose down
  echo "stack stopped; MinIO warehouse kept in its volume."
fi
