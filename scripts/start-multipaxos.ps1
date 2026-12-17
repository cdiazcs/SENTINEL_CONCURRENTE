# Arranque de nodos Multi-Paxos de SENTINEL-D en Windows (sin dependencias externas).
#
# Un nodo por laptop (primer plano, Ctrl+C para detener; los datos se conservan):
#   powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Config config/cluster-multipaxos3.conf -Id p1 [-Bind 0.0.0.0] [-Data data/multipaxos/p1]
# Clúster local de 3 procesos en 127.0.0.1 (segundo plano, registra los PID en data/multipaxos-local/pids.txt):
#   powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Local                # reinicio normal: reutiliza los datos
#   powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Local -NewCluster    # clúster de pruebas NUEVO: borra solo data/multipaxos-local/p1..p3
#   powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Stop                 # detiene solo los PID registrados por este script
# Consultas (usan MultiPaxosCli con la configuración del clúster):
#   powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Cli status
#   powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Cli 'submit --count 5'
#   powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Cli 'events --node p2'
#   powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Config config/cluster-multipaxos3.conf -Cli 'load --events 1000 --clients 8'
param(
    [string]$Config = "",
    [string]$Id = "",
    [string]$Bind = "",
    [string]$Data = "",
    [switch]$Local,
    [switch]$NewCluster,
    [switch]$Stop,
    [string]$Cli = "",
    [int]$BasePort = 9301,
    [string]$Dir = "data/multipaxos-local",
    [switch]$Build
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$marker = Join-Path $Dir '.sentinel-multipaxos-local'
$pidFile = Join-Path $Dir 'pids.txt'
$localConf = Join-Path $Dir 'cluster.conf'

# Compilamos solo si falta el build o si se pide.
if ($Build -or -not (Test-Path build/java/sentinel/consensus/multipaxos/MultiPaxosMain.class)) {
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
    & java -cp build/java sentinel.consensus.multipaxos.MultiPaxosCli --config $conf @($Cli -split '\s+' | Where-Object { $_ })
    exit $LASTEXITCODE
}

if ($Local) {
    if ((Get-OwnProcesses).Count -gt 0) { throw "ya hay nodos locales en ejecución; use -Stop primero" }
    if ($NewCluster -and (Test-Path $Dir)) {
        # Borramos solo un directorio creado por este script (tiene la marca).
        if (-not (Test-Path $marker)) { throw "$Dir no fue creado por start-multipaxos; no se borra" }
        foreach ($n in 'p1', 'p2', 'p3') { if (Test-Path (Join-Path $Dir $n)) { Remove-Item -Recurse -Force (Join-Path $Dir $n) } }
        Write-Host "Clúster de pruebas nuevo: datos anteriores de $Dir eliminados."
    }
    New-Item -ItemType Directory -Force -Path $Dir | Out-Null
    Set-Content -Path $marker -Value 'creado por scripts/start-multipaxos' -Encoding ascii
    if (-not (Test-Path $localConf)) {
        # Configuración de localhost: app 9301..9303, RPC = app + 1000.
        $lines = @('cluster.name = multipaxos-local', 'cluster.algo = multipaxos', 'cluster.members = p1, p2, p3',
            'timeout.connect_ms = 2000', 'timeout.read_ms = 5000', 'timeout.request_ms = 5000',
            'timeout.heartbeat_ms = 150', 'timeout.election_min_ms = 600', 'timeout.election_max_ms = 1200')
        for ($i = 1; $i -le 3; $i++) {
            $lines += "node.p$i.host = 127.0.0.1", "node.p$i.port = $($BasePort + $i - 1)", "node.p$i.lang = java", "node.p$i.data_dir = $Dir/p$i"
        }
        Set-Content -Path $localConf -Value $lines -Encoding utf8
    }
    $entries = @()
    foreach ($n in 'p1', 'p2', 'p3') {
        $p = Start-Process -PassThru -WindowStyle Hidden -FilePath java `
            -ArgumentList '-cp', 'build/java', 'sentinel.consensus.multipaxos.MultiPaxosMain', '--config', $localConf, '--id', $n `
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
$cmd = @('-cp', 'build/java', 'sentinel.consensus.multipaxos.MultiPaxosMain', '--config', $Config, '--id', $Id)
if ($Bind) { $cmd += '--bind', $Bind }
if ($Data) { $cmd += '--data', $Data }
& java @cmd
exit $LASTEXITCODE
