# Verificacion reproducible de la Fase I en Windows: compila y ejecuta todas las pruebas de interoperabilidad.
# Uso: powershell -ExecutionPolicy Bypass -File scripts/verify-phase1.ps1
# Cada paso imprime PASS, FAIL o PENDING (herramienta ausente). No instala nada ni toca el firewall.
$ErrorActionPreference = 'Continue'
Set-Location (Split-Path -Parent $PSScriptRoot)
$results = [ordered]@{}
$py = if (Test-Path .venv/Scripts/python.exe) { (Resolve-Path .venv/Scripts/python.exe).Path } else { 'python' }
$env:PATH = (Split-Path $py) + [IO.Path]::PathSeparator + $env:PATH
$hasGo = [bool](Get-Command go -ErrorAction SilentlyContinue)

function Step([string]$name, [scriptblock]$body) {
    Write-Host "==> $name"
    & $body
    $script:results[$name] = if ($LASTEXITCODE -eq 0) { 'PASS' } else { 'FAIL' }
}
function Pending([string]$name, [string]$why) { Write-Host "==> $name"; Write-Host "PENDING: $why"; $script:results[$name] = 'PENDING' }

Step 'java: compilacion y suite completa' { powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test }
Step 'oraculo v0.2 (148 vectores)' { & $py common/test-vectors/v02-draft/oracle_v02.py }
Step 'python: unittest (unitarias + cruzadas)' { & $py -m unittest discover -s tests -t . }
if ($hasGo) {
    Step 'go: gofmt' { $bad = & gofmt -l nodes/go; if ($bad) { $bad; $global:LASTEXITCODE = 1 } else { $global:LASTEXITCODE = 0 } }
    Step 'go: vet' { go vet ./... }
    Step 'go: test' { go test ./... }
    if ((& go env CGO_ENABLED) -eq '1' -and (Get-Command gcc -ErrorAction SilentlyContinue)) {
        Step 'go: test -race' { go test -race ./... }
    } else { Pending 'go: test -race' 'requiere CGO_ENABLED=1 y un compilador C (gcc) en Windows' }
} else {
    foreach ($n in @('go: gofmt', 'go: vet', 'go: test', 'go: test -race')) { Pending $n 'Go no instalado' }
}

# Smoke test original (tests/smoke.py sin cambios) contra los nodos disponibles; solo se detienen los procesos iniciados aqui.
$started = @()
try {
    $started += Start-Process -PassThru -NoNewWindow -FilePath $py -ArgumentList 'nodes/python/node.py', '--host', '127.0.0.1', '--port', '9101'
    $started += Start-Process -PassThru -NoNewWindow -FilePath java -ArgumentList '-cp', 'build/java', 'Node', '127.0.0.1', '9102'
    $targets = @('127.0.0.1:9101', '127.0.0.1:9102')
    if ($hasGo) {
        & go build -o build/go/node.exe ./nodes/go
        $started += Start-Process -PassThru -NoNewWindow -FilePath build/go/node.exe -ArgumentList '-host', '127.0.0.1', '-port', '9103'
        $targets += '127.0.0.1:9103'
    }
    Start-Sleep -Seconds 3
    Step ('smoke.py original: ' + ($targets -join ' ')) { & $py tests/smoke.py --targets @targets }
} finally {
    foreach ($p in $started) { if ($p -and -not $p.HasExited) { Stop-Process -Id $p.Id -Force } }
}

Write-Host ''
Write-Host 'RESUMEN FASE I'
$results.GetEnumerator() | ForEach-Object { Write-Host ('{0,-8} {1}' -f $_.Value, $_.Key) }
if ($results.Values -contains 'FAIL') { exit 1 }
exit 0
