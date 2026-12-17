# Arranque de réplicas PBFT (Go) de SENTINEL-D en Windows (sin dependencias externas además de Go para compilar).
#
# Claves (una privada por réplica, en un directorio ignorado por Git):
#   powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Keygen -Config config/cluster-pbft4.conf [-Keys data/pbft-keys]
# Una réplica por laptop (primer plano, Ctrl+C para detener):
#   powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Config config/cluster-pbft4.conf -Id p1 [-Keys data/pbft-keys] [-Bind 0.0.0.0]
# Clúster local de 4 procesos en 127.0.0.1 (PID en data/pbft-local/pids.txt):
#   powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Local [-NewCluster]
#   powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Stop
# Consultas:
#   powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Cli status
#   powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Cli 'submit -count 3'
#   powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Cli 'events -node p2'
#   powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Cli 'load -events 1000 -clients 8'
param(
    [string]$Config = "",
    [string]$Id = "",
    [string]$Bind = "",
    [string]$Keys = "",
    [switch]$Keygen,
    [switch]$Local,
    [switch]$NewCluster,
    [switch]$Stop,
    [string]$Cli = "",
    [int]$BasePort = 9401,
    [string]$Dir = "data/pbft-local",
    [switch]$Build
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$marker = Join-Path $Dir '.sentinel-pbft-local'
$pidFile = Join-Path $Dir 'pids.txt'
$localConf = Join-Path $Dir 'cluster.conf'
$localKeys = Join-Path $Dir 'keys'
$bin = 'build/go/pbft.exe'

# Buscamos Go; no se instala nada automáticamente.
$goBin = 'C:\Program Files\Go\bin'
if (-not (Get-Command go -ErrorAction SilentlyContinue) -and (Test-Path $goBin)) { $env:PATH = $goBin + ';' + $env:PATH }
if ($Build -or -not (Test-Path $bin)) {
    if (-not (Get-Command go -ErrorAction SilentlyContinue)) { Write-Host 'Go no está instalado: PBFT no se puede compilar (PENDING)'; exit 4 }
    New-Item -ItemType Directory -Force -Path build/go | Out-Null
    # -trimpath y -s: con Smart App Control algunas variantes del binario quedan bloqueadas.
    & go build -trimpath -ldflags=-s -o $bin ./nodes/go/cmd/pbft
    if ($LASTEXITCODE -ne 0) { throw 'falló la compilación Go' }
}

function Get-OwnProcesses {
    if (-not (Test-Path $pidFile)) { return @() }
    $own = @()
    foreach ($line in Get-Content $pidFile) {
        $parts = $line -split ' '
        if ($parts.Count -lt 3) { continue }
        $p = Get-Process -Id ([int]$parts[1]) -ErrorAction SilentlyContinue
        if ($p -and $p.StartTime.ToUniversalTime().Ticks -eq [long]$parts[2]) { $own += [pscustomobject]@{ Id = $parts[0]; Proc = $p } }
    }
    return $own
}

if ($Keygen) {
    if (-not $Config) { throw 'indique -Config' }
    $k = if ($Keys) { $Keys } else { 'data/pbft-keys' }
    & $bin keygen -config $Config -keys $k
    exit $LASTEXITCODE
}

if ($Stop) {
    $own = Get-OwnProcesses
    foreach ($o in $own) { Write-Host "Deteniendo $($o.Id) (PID $($o.Proc.Id))"; Stop-Process -Id $o.Proc.Id -Force }
    if (Test-Path $pidFile) { Remove-Item $pidFile }
    Write-Host "Detenidos: $($own.Count). Los datos en $Dir se conservan."
    exit 0
}

if ($Cli) {
    $conf = if ($Config) { $Config } else { $localConf }
    $k = if ($Keys) { $Keys } else { $localKeys }
    $parts = @($Cli -split '\s+' | Where-Object { $_ })
    $sub = $parts[0]
    $rest = @($parts | Select-Object -Skip 1)
    if ($sub -eq 'status' -or $sub -eq 'events') { & $bin $sub -config $conf @rest } else { & $bin $sub -config $conf -keys $k @rest }
    exit $LASTEXITCODE
}

if ($Local) {
    if ((Get-OwnProcesses).Count -gt 0) { throw 'ya hay réplicas locales en ejecución; use -Stop primero' }
    if ($NewCluster -and (Test-Path $Dir)) {
        if (-not (Test-Path $marker)) { throw "$Dir no fue creado por start-pbft; no se borra" }
        foreach ($n in 'p1', 'p2', 'p3', 'p4') { if (Test-Path (Join-Path $Dir $n)) { Remove-Item -Recurse -Force (Join-Path $Dir $n) } }
        Write-Host "Clúster de pruebas nuevo: datos anteriores de $Dir eliminados (las claves se conservan)."
    }
    New-Item -ItemType Directory -Force -Path $Dir | Out-Null
    Set-Content -Path $marker -Value 'creado por scripts/start-pbft' -Encoding ascii
    if (-not (Test-Path $localConf)) {
        # Configuración de localhost: app 9401..9404, RPC = app + 1000.
        $lines = @('cluster.name = pbft-local', 'cluster.algo = pbft', 'cluster.members = p1, p2, p3, p4',
            'timeout.connect_ms = 2000', 'timeout.read_ms = 5000', 'timeout.request_ms = 5000',
            'timeout.election_min_ms = 1000', 'timeout.election_max_ms = 2000')
        for ($i = 1; $i -le 4; $i++) {
            $lines += "node.p$i.host = 127.0.0.1", "node.p$i.port = $($BasePort + $i - 1)", "node.p$i.lang = go", "node.p$i.data_dir = $Dir/p$i"
        }
        Set-Content -Path $localConf -Value $lines -Encoding utf8
    }
    if (-not (Test-Path (Join-Path $localKeys 'p1.key'))) {
        & $bin keygen -config $localConf -keys $localKeys
        if ($LASTEXITCODE -ne 0) { throw 'no se pudieron generar las claves' }
    }
    $entries = @()
    foreach ($n in 'p1', 'p2', 'p3', 'p4') {
        $p = Start-Process -PassThru -WindowStyle Hidden -FilePath $bin `
            -ArgumentList 'node', '-config', $localConf, '-id', $n, '-keys', $localKeys `
            -RedirectStandardOutput (Join-Path $Dir "$n.out.log") -RedirectStandardError (Join-Path $Dir "$n.err.log")
        $entries += "$n $($p.Id) $($p.StartTime.ToUniversalTime().Ticks)"
        Write-Host "Iniciada $n (PID $($p.Id)), registro en $Dir/$n.out.log"
    }
    Set-Content -Path $pidFile -Value $entries -Encoding ascii
    Write-Host "Configuración: $localConf. Consulte con: -Cli status"
    exit 0
}

if (-not $Config -or -not $Id) { throw 'indique -Config y -Id, o use -Local, -Stop, -Keygen o -Cli' }
$k = if ($Keys) { $Keys } else { 'data/pbft-keys' }
$cmd = @('node', '-config', $Config, '-id', $Id, '-keys', $k)
if ($Bind) { $cmd += '-bind', $Bind }
& $bin @cmd
exit $LASTEXITCODE
