# Dashboard de SENTINEL-D en Windows (PowerShell 5.1 o posterior, sin dependencias externas).
#
# Primer plano (Ctrl+C para detener):
#   powershell -ExecutionPolicy Bypass -File scripts/start-dashboard.ps1 [-Config data/raft-local/cluster.conf] [-Demo]
#   Varios algoritmos: -Config 'data/raft-local/cluster.conf,data/multipaxos-local/cluster.conf,data/pbft-local/cluster.conf' 
# Segundo plano (registra el PID en data/dashboard/pid.txt) y detención solo de ese proceso:
#   powershell -ExecutionPolicy Bypass -File scripts/start-dashboard.ps1 -Background -Demo
#   powershell -ExecutionPolicy Bypass -File scripts/start-dashboard.ps1 -Stop
# Acceso desde la LAN (otra laptop o un teléfono): -BindHost <IP privada de esta laptop>. El firewall no se toca.
param(
    [string]$Config = "data/raft-local/cluster.conf",
    [string]$BindHost = "127.0.0.1",
    [int]$Port = 8080,
    [switch]$Demo,
    [int]$RefreshMs = 1500,
    [int]$ConnectTimeoutMs = 1000,
    [int]$ReadTimeoutMs = 2500,
    [switch]$Background,
    [switch]$Stop
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$dir = 'data/dashboard'
$pidFile = Join-Path $dir 'pid.txt'
$py = 'python'
if (Test-Path .venv/Scripts/python.exe) { $py = (Resolve-Path .venv/Scripts/python.exe).Path }

# Devuelve el proceso registrado solo si sigue vivo con la misma hora de inicio.
function Get-OwnDashboard {
    if (-not (Test-Path $pidFile)) { return $null }
    $parts = (Get-Content $pidFile -TotalCount 1) -split ' '
    if ($parts.Count -lt 2) { return $null }
    $p = Get-Process -Id ([int]$parts[0]) -ErrorAction SilentlyContinue
    if ($p -and $p.StartTime.ToUniversalTime().Ticks -eq [long]$parts[1]) { return $p }
    return $null
}

if ($Stop) {
    $p = Get-OwnDashboard
    if ($p) { Write-Host "Deteniendo el dashboard (PID $($p.Id))"; Stop-Process -Id $p.Id -Force }
    else { Write-Host 'No hay un dashboard iniciado por este script.' }
    if (Test-Path $pidFile) { Remove-Item $pidFile }
    exit 0
}

# Varios clústeres autorizados separados por comas (por ejemplo Raft, Multi-Paxos y PBFT).
$cfgArgs = @()
foreach ($c in ($Config -split ',' | ForEach-Object { $_.Trim() } | Where-Object { $_ })) {
    if (-not (Test-Path $c)) { throw "no existe $c (para un clúster local: scripts/start-raft.ps1 -Local)" }
    $cfgArgs += '--config', $c
}
$dashArgs = @('client/server.py') + $cfgArgs + @('--host', $BindHost, '--port', "$Port", '--refresh-ms', "$RefreshMs",
    '--connect-timeout-ms', "$ConnectTimeoutMs", '--read-timeout-ms', "$ReadTimeoutMs")
if ($Demo) { $dashArgs += '--demo' }

if ($Background) {
    if (Get-OwnDashboard) { throw 'ya hay un dashboard iniciado por este script; use -Stop primero' }
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
    $p = Start-Process -PassThru -WindowStyle Hidden -FilePath $py -ArgumentList $dashArgs `
        -RedirectStandardOutput (Join-Path $dir 'out.log') -RedirectStandardError (Join-Path $dir 'err.log')
    Set-Content -Path $pidFile -Value "$($p.Id) $($p.StartTime.ToUniversalTime().Ticks)" -Encoding ascii
    Start-Sleep -Seconds 1
    if ($p.HasExited) { Get-Content (Join-Path $dir 'err.log'); throw 'el dashboard terminó al iniciar' }
    Write-Host "Dashboard iniciado (PID $($p.Id)): http://${BindHost}:$Port  registro en $dir"
    exit 0
}
& $py @dashArgs
exit $LASTEXITCODE
