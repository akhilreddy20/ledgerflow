<#
  Re-runs the test suite and saves the output to docs/evidence as UTF-8 text (readable on GitHub).
  Windows PowerShell's `>` / Out-File default to UTF-16, which is why the first evidence files looked garbled.

  Usage (from the repo root, stack already running with `docker compose up -d --build`):
    powershell -ExecutionPolicy Bypass -File scripts/capture-evidence.ps1
    powershell -ExecutionPolicy Bypass -File scripts/capture-evidence.ps1 -SkipChaos -Rate 500
#>
param(
  [int]$Rate = 300,
  [string]$Duration = "60s",
  [switch]$SkipChaos,
  [switch]$SkipLoad
)
$ErrorActionPreference = "Continue"
# Node writes UTF-8; without this PowerShell decodes it with the OEM code page and turns ✔ and ₹ into mojibake.
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = [System.Text.Encoding]::UTF8
$env:NO_COLOR = "1"
$out = Join-Path $PSScriptRoot "..\docs\evidence"
New-Item -ItemType Directory -Force -Path $out | Out-Null

function Save([string]$name, [string]$command) {
  Write-Host "==> $command" -ForegroundColor Cyan
  # cmd /c keeps stderr as plain text (PowerShell 5 wraps native stderr in error records).
  $text = cmd /c "chcp 65001 >nul & $command 2>&1" | Out-String
  $header = "# $command`r`n# $(Get-Date -Format o) on $env:COMPUTERNAME`r`n`r`n"
  [System.IO.File]::WriteAllText((Join-Path $out $name), $header + $text, (New-Object System.Text.UTF8Encoding $false))
  Write-Host ($text.Split("`n") | Select-Object -Last 6 | Out-String)
}

Save "unit.txt" "npm test"
Save "e2e.txt" "npm run e2e"

if (-not $SkipChaos) {
  cmd /c "docker compose -f docker-compose.yml -f docker-compose.chaos.yml up -d payments"
  Start-Sleep -Seconds 15
  Save "e2e-chaos.txt" "npm run e2e -- --chaos"
  cmd /c "docker compose up -d payments"
}

if (-not $SkipLoad) {
  Save "k6-transfers.txt" "k6 run --summary-export docs/evidence/k6-transfers.json -e RATE=$Rate -e DURATION=$Duration load/transfers.js"
  Save "invariants.txt" "npm run invariants"
}

Write-Host "Saved to docs/evidence. Copy the achieved TPS and p99 into docs/LOAD_TESTING.md > Results." -ForegroundColor Green
