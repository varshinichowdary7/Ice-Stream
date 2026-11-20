#!/usr/bin/env bash
# Bring up the whole IceStream backend and wire it together:
#   Docker stack -> Kafka topics -> Iceberg tables -> Flink ingestion job.
#
#   ./scripts/up.sh
#
# Run from the repo root with the project venv active (python on PATH).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

wait_health() {
  local name="icestream-$1"
  echo -n "waiting for $1"
  for _ in $(seq 1 30); do
    local s
    s=$(docker inspect -f '{{.State.Health.Status}}' "$name" 2>/dev/null || echo "missing")
    if [ "$s" = "healthy" ]; then echo " ... healthy"; return 0; fi
    echo -n "."; sleep 3
  done
  echo " ... TIMED OUT"; return 1
}

echo "==> starting Docker stack (Kafka, MinIO, Iceberg REST, Flink)"
docker compose up -d --build

wait_health kafka
wait_health iceberg-rest

echo "==> creating Kafka topics"
python scripts/init_kafka.py

echo "==> creating Iceberg namespace + tables"
python scripts/init_lakehouse.py

echo "==> submitting the Flink Kafka->Iceberg ingestion job"
bash scripts/submit_flink.sh

cat <<'DONE'

IceStream backend is up. Next:
  1) observability service :  uvicorn observability.service:app --port 8020
  2) dashboard            :  cd web && npm run dev     (http://localhost:3002)
  3) stream some events   :  python -m generator.produce
Flink UI: http://localhost:18081   MinIO console: http://localhost:9001 (admin/password)
DONE
