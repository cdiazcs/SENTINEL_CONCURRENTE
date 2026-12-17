# Verificación reproducible de la Fase V (PBFT en Go) en Windows.
# Uso: powershell -ExecutionPolicy Bypass -File scripts/verify-pbft.ps1 [-Bench]
# gofmt, go vet, PB-01..PB-46 con 4 procesos reales y -race (si hay gcc); con -Bench, 1000 y 10000 eventos.
# Las pruebas solo detienen los procesos que ellas mismas inician.
param([switch]$Bench)
$ErrorActionPreference = 'Continue'
Set-Location (Split-Path -Parent $PSScriptRoot)
$goBin = 'C:\Program Files\Go\bin'
if (-not (Get-Command go -ErrorAction SilentlyContinue) -and (Test-Path $goBin)) { $env:PATH = $goBin + ';' + $env:PATH }
if (-not (Get-Command go -ErrorAction SilentlyContinue)) { Write-Host 'PENDING: Go no está instalado; PBFT no se verificó'; exit 4 }
$gcc = 'C:\msys64\ucrt64\bin'
if (-not (Get-Command gcc -ErrorAction SilentlyContinue) -and (Test-Path $gcc)) { $env:PATH = $gcc + ';' + $env:PATH }
$results = [ordered]@{}
$fmt = & gofmt -l nodes/go/consensus/pbft nodes/go/cmd/pbft
$results['gofmt'] = if (-not $fmt) { 'PASS' } else { 'FAIL' }
& go vet ./nodes/go/...
$results['go vet'] = if ($LASTEXITCODE -eq 0) { 'PASS' } else { 'FAIL' }
& go test -count=1 -timeout 900s ./nodes/go/consensus/pbft/
$results['PB-01..PB-46 (procesos reales)'] = if ($LASTEXITCODE -eq 0) { 'PASS' } else { 'FAIL' }
if (Get-Command gcc -ErrorAction SilentlyContinue) {
    # Smart App Control puede bloquear el binario de prueba: compilamos con -trimpath y -s.
    $env:CGO_ENABLED = '1'
    $exe = Join-Path $env:TEMP 'sentinel-pbft-race.exe'
    & go test -race -trimpath -ldflags=-s -c -o $exe ./nodes/go/consensus/pbft/
    if ($LASTEXITCODE -eq 0) {
        Push-Location nodes/go/consensus/pbft
        & $exe -test.run 'TestPB(0|1|46)' -test.count 2
        $results['-race (unidad y PB-46 en un proceso)'] = if ($LASTEXITCODE -eq 0) { 'PASS' } else { 'FAIL' }
        Pop-Location
        Remove-Item $exe -ErrorAction SilentlyContinue
    } else { $results['-race'] = 'FAIL' }
} else { $results['-race (sin gcc)'] = 'PENDING' }
if ($Bench) {
    $env:PBFT_BENCH = '1000,10000'
    & go test -count=1 -timeout 1500s -run TestPBBench -v ./nodes/go/consensus/pbft/
    $results['carga 1000 y 10000 eventos'] = if ($LASTEXITCODE -eq 0) { 'PASS' } else { 'FAIL' }
    Remove-Item Env:PBFT_BENCH
}
Write-Host ''
Write-Host '==== Resumen Fase V ===='
foreach ($k in $results.Keys) { Write-Host ("{0,-8} {1}" -f $results[$k], $k) }
if ($results.Values -contains 'FAIL') { exit 1 } else { exit 0 }
