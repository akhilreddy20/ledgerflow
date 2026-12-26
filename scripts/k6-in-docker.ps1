<#
  Runs k6 INSIDE the compose network (talks to http://ledger:3001 directly), bypassing Docker Desktop's
  Windows port forwarding. Use it to check whether latency spikes come from the host network path.

    powershell -ExecutionPolicy Bypass -File scripts/k6-in-docker.ps1 -Rate 200
    powershell -ExecutionPolicy Bypass -File scripts/k6-in-docker.ps1 -Rate 400 -Mode ramp -Duration 2m
#>
param(
  [int]$Rate = 200,
  [string]$Duration = "60s",
  [string]$Mode = "constant",
  [string]$Export = "docs/evidence/k6-transfers-docker.json"
)
$root = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path

# The ledger may still be (re)starting - e.g. right after `docker compose restart ledger`.
$deadline = (Get-Date).AddSeconds(90)
while ($true) {
  try { if ((Invoke-WebRequest -UseBasicParsing -TimeoutSec 3 http://localhost:3001/ready).StatusCode -eq 200) { break } } catch {}
  if ((Get-Date) -gt $deadline) { Write-Host "ledger is not ready on :3001 - check: docker compose ps" -ForegroundColor Red; exit 1 }
  Start-Sleep -Seconds 2
}
docker run --rm -i --network ledgerflow_default `
  -v "${root}\load:/load:ro" -v "${root}\docs\evidence:/out" `
  grafana/k6:0.54.0 run `
  --summary-export "/out/$(Split-Path $Export -Leaf)" `
  -e LEDGER_URL=http://ledger:3001 -e RATE=$Rate -e DURATION=$Duration -e MODE=$Mode `
  /load/transfers.js
