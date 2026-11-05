#!/usr/bin/env bash
# Submit the Kafka -> Iceberg ingestion job to the running Flink cluster.
#
#   ./scripts/submit_flink.sh
#
# It runs flink/sql/ingest.sql (mounted into the jobmanager at /opt/sql) through
# the Flink SQL client. The two INSERTs are submitted as one detached streaming
# job; watch it at the Flink UI on http://localhost:18081.
set -euo pipefail

# Git Bash on Windows rewrites /opt/... container paths into host paths; disable that.
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

docker compose exec -T flink-jobmanager /opt/flink/bin/sql-client.sh -f /opt/sql/ingest.sql
echo "submitted. See the running job at http://localhost:18081"
