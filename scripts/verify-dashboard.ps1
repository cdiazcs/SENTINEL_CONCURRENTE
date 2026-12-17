# Verificación de la Fase IX-A (dashboard) en Windows.
# Uso: powershell -ExecutionPolicy Bypass -File scripts/verify-dashboard.ps1
# Compila Java si falta, ejecuta UI-01..UI-20 (nodos falsos por TCP), UI-21..UI-40 (3 procesos Raft reales y,
# si hay Edge o Chrome instalados, navegador headless) y RF-61..RF-65. Solo se detienen los procesos que inician las pruebas.
$ErrorActionPreference = 'Continue'
Set-Location (Split-Path -Parent $PSScriptRoot)
$py = 'python'
if (Test-Path .venv/Scripts/python.exe) { $py = (Resolve-Path .venv/Scripts/python.exe).Path }
$results = [ordered]@{}
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test -Filter fase9a
$results['java: RF-61..RF-65 (solicitudes concurrentes)'] = if ($LASTEXITCODE -eq 0) { 'PASS' } else { 'FAIL' }
& $py -m unittest tests.python.test_dashboard -v
$results['python: UI-01..UI-20'] = if ($LASTEXITCODE -eq 0) { 'PASS' } else { 'FAIL' }
& $py -m unittest tests.integration.test_dashboard_raft -v
$results['python: UI-21..UI-40 (Raft real)'] = if ($LASTEXITCODE -eq 0) { 'PASS' } else { 'FAIL' }
Write-Host ''
Write-Host '==== Resumen Fase IX-A ===='
foreach ($k in $results.Keys) { Write-Host ("{0,-8} {1}" -f $results[$k], $k) }
Write-Host 'Los casos marcados "skipped" (sin navegador o sin Java) son PENDING, no PASS.'
if ($results.Values -contains 'FAIL') { exit 1 } else { exit 0 }
