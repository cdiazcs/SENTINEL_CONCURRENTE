# Verificación reproducible de la Fase III (Raft) en Windows.
# Uso: powershell -ExecutionPolicy Bypass -File scripts/verify-raft.ps1 [-Bench]
# Compila con javac --release 21, ejecuta las suites fase3 (persistencia, unidad, JVM y procesos reales)
# y, con -Bench, la carga inicial de 1000 eventos con 3 procesos. Solo se detienen los procesos que inician las pruebas.
param([switch]$Bench)
$ErrorActionPreference = 'Continue'
Set-Location (Split-Path -Parent $PSScriptRoot)
# El cliente Go de RF-47 se usa si Go está instalado; si no, esa prueba queda PENDING.
$goBin = 'C:\Program Files\Go\bin'
if (-not (Get-Command go -ErrorAction SilentlyContinue) -and (Test-Path $goBin)) { $env:PATH = $goBin + ';' + $env:PATH }
$results = [ordered]@{}
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test -Filter fase3
$results['java: suites fase3 (RS, RF, regresión)'] = if ($LASTEXITCODE -eq 0) { 'PASS' } else { 'FAIL' }
if ($Bench) {
    & java -cp 'build/java;build/java-test' sentinel.consensus.raft.RaftLoadBench 1000x1
    $results['carga inicial 1000 eventos'] = if ($LASTEXITCODE -eq 0) { 'PASS' } else { 'FAIL' }
}
Write-Host ''
Write-Host '==== Resumen Fase III ===='
foreach ($k in $results.Keys) { Write-Host ("{0,-8} {1}" -f $results[$k], $k) }
if ($results.Values -contains 'FAIL') { exit 1 } else { exit 0 }
