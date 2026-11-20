<#
.SYNOPSIS
  Stop the IceStream Docker stack. Pass -Volumes to also delete the MinIO data.

.EXAMPLE
  ./scripts/down.ps1            # stop containers (keep the warehouse)
  ./scripts/down.ps1 -Volumes   # stop + wipe the lakehouse data
#>
param([switch]$Volumes)
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")

if ($Volumes) {
  docker compose down --volumes
  Write-Host "stack stopped; MinIO warehouse wiped."
} else {
  docker compose down
  Write-Host "stack stopped; MinIO warehouse kept in its volume."
}
