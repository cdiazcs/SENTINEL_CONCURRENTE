# Arranque de nodos Raft de SENTINEL-D en Windows (sin dependencias externas).
#
# Un nodo por laptop (primer plano, Ctrl+C para detener; los datos se conservan):
#   powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Config config/cluster-raft3.conf -Id r1 [-Bind 0.0.0.0] [-Data data/raft/r1]
# Clúster local de 3 procesos en 127.0.0.1 (segundo plano, registra los PID en data/raft-local/pids.txt):
#   powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Local                # reinicio normal: reutiliza los datos
#   powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Local -NewCluster    # clúster de pruebas NUEVO: borra solo data/raft-local/r1..r3
#   powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Stop                 # detiene solo los PID registrados por este script
# Consultas (usan RaftCli con la configuración del clúster):
#   powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Cli status
#   powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Cli 'submit --count 5'
#   powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Cli 'events --node r2'
#   powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Config config/cluster-raft3.conf -Cli 'load --events 1000 --clients 8'
param(
    [string]$Config = "",
    [string]$Id = "",
    [string]$Bind = "",
    [string]$Data = "",
    [switch]$Local,
    [switch]$NewCluster,
    [switch]$Stop,
    [string]$Cli = "",
    [int]$BasePort = 9201,
    [string]$Dir = "data/raft-local",
    [switch]$Build
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$marker = Join-Path $Dir '.sentinel-raft-local'
$pidFile = Join-Path $Dir 'pids.txt'
$localConf = Join-Path $Dir 'cluster.conf'

# Compilamos solo si falta el build o si se pide.
if ($Build -or -not (Test-Path build/java/sentinel/consensus/raft/RaftMain.class)) {
    powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1
    if ($LASTEXITCODE -ne 0) { throw 'falló la compilación Java' }
}

# Devuelve los procesos registrados que siguen vivos y son realmente los que iniciamos (mismo PID y misma hora de inicio).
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

if ($Stop) {
    $own = Get-OwnProcesses
    foreach ($o in $own) { Write-Host "Deteniendo $($o.Id) (PID $($o.Proc.Id))"; Stop-Process -Id $o.Proc.Id -Force }
    if (Test-Path $pidFile) { Remove-Item $pidFile }
    Write-Host "Detenidos: $($own.Count). Los datos en $Dir se conservan."
    exit 0
}

if ($Cli) {
    $conf = if ($Config) { $Config } else { $localConf }
    & java -cp build/java sentinel.consensus.raft.RaftCli --config $conf @($Cli -split '\s+' | Where-Object { $_ })
    exit $LASTEXITCODE
}

if ($Local) {
    if ((Get-OwnProcesses).Count -gt 0) { throw "ya hay nodos locales en ejecución; use -Stop primero" }
    if ($NewCluster -and (Test-Path $Dir)) {
        # Borramos solo un directorio creado por este script (tiene la marca).
        if (-not (Test-Path $marker)) { throw "$Dir no fue creado por start-raft; no se borra" }
        foreach ($n in 'r1', 'r2', 'r3') { if (Test-Path (Join-Path $Dir $n)) { Remove-Item -Recurse -Force (Join-Path $Dir $n) } }
        Write-Host "Clúster de pruebas nuevo: datos anteriores de $Dir eliminados."
    }
    New-Item -ItemType Directory -Force -Path $Dir | Out-Null
    Set-Content -Path $marker -Value 'creado por scripts/start-raft' -Encoding ascii
    if (-not (Test-Path $localConf)) {
        # Configuración de localhost: app 9201..9203, RPC = app + 1000.
        $lines = @('cluster.name = raft-local', 'cluster.algo = raft', 'cluster.members = r1, r2, r3',
            'timeout.connect_ms = 2000', 'timeout.read_ms = 5000', 'timeout.request_ms = 5000',
            'timeout.heartbeat_ms = 150', 'timeout.election_min_ms = 600', 'timeout.election_max_ms = 1200')
        for ($i = 1; $i -le 3; $i++) {
            $lines += "node.r$i.host = 127.0.0.1", "node.r$i.port = $($BasePort + $i - 1)", "node.r$i.lang = java", "node.r$i.data_dir = $Dir/r$i"
        }
        Set-Content -Path $localConf -Value $lines -Encoding utf8
    }
    $entries = @()
    foreach ($n in 'r1', 'r2', 'r3') {
        $p = Start-Process -PassThru -WindowStyle Hidden -FilePath java `
            -ArgumentList '-cp', 'build/java', 'sentinel.consensus.raft.RaftMain', '--config', $localConf, '--id', $n `
            -RedirectStandardOutput (Join-Path $Dir "$n.out.log") -RedirectStandardError (Join-Path $Dir "$n.err.log")
        $entries += "$n $($p.Id) $($p.StartTime.ToUniversalTime().Ticks)"
        Write-Host "Iniciado $n (PID $($p.Id)), registro en $Dir/$n.err.log"
    }
    Set-Content -Path $pidFile -Value $entries -Encoding ascii
    Write-Host "Configuración: $localConf. Consulte con: -Cli status"
    exit 0
}

if (-not $Config -or -not $Id) { throw 'indique -Config y -Id, o use -Local, -Stop o -Cli' }
# Nodo en primer plano para una laptop; los datos nunca se borran aquí.
$cmd = @('-cp', 'build/java', 'sentinel.consensus.raft.RaftMain', '--config', $Config, '--id', $Id)
if ($Bind) { $cmd += '--bind', $Bind }
if ($Data) { $cmd += '--data', $Data }
& java @cmd
exit $LASTEXITCODE
