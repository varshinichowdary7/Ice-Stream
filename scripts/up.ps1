<#
.SYNOPSIS
  Bring up the whole IceStream backend: Docker stack -> Kafka topics ->
  Iceberg tables -> Flink ingestion job.

.DESCRIPTION
  Run from the repo root with the project venv active (python on PATH):
      ./scripts/up.ps1
#>
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")

function Wait-Health($name) {
  Write-Host -NoNewline "waiting for $name"
  for ($i = 0; $i -lt 30; $i++) {
    $s = (docker inspect -f '{{.State.Health.Status}}' "icestream-$name" 2>$null)
    if ($s -eq "healthy") { Write-Host " ... healthy"; return }
    Write-Host -NoNewline "."; Start-Sleep -Seconds 3
  }
  throw "$name did not become healthy"
}

Write-Host "==> starting Docker stack (Kafka, MinIO, Iceberg REST, Flink)"
docker compose up -d --build

Wait-Health "kafka"
Wait-Health "iceberg-rest"

Write-Host "==> creating Kafka topics"
python scripts/init_kafka.py

Write-Host "==> creating Iceberg namespace + tables"
python scripts/init_lakehouse.py

Write-Host "==> submitting the Flink Kafka->Iceberg ingestion job"
docker compose exec -T flink-jobmanager /opt/flink/bin/sql-client.sh -f /opt/sql/ingest.sql
if ($LASTEXITCODE -ne 0) { throw "Flink SQL job submission failed" }

Write-Host ""
Write-Host "IceStream backend is up. Next:"
Write-Host "  1) observability service :  uvicorn observability.service:app --port 8020"
Write-Host "  2) dashboard            :  cd web && npm run dev     (http://localhost:3002)"
Write-Host "  3) stream some events   :  python -m generator.produce"
Write-Host "Flink UI: http://localhost:18081   MinIO console: http://localhost:9001 (admin/password)"
