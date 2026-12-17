# Verifica el entorno de SENTINEL-D en Windows sin instalar nada ni tocar el firewall.
# Uso: powershell -ExecutionPolicy Bypass -File scripts/check-env.ps1 [-Config config/local.conf]
# Salida: OK / FALTA / AVISO por requisito; codigo 0 si no falta nada obligatorio, 1 si falta algo.
param([string]$Config = '')
$ErrorActionPreference = 'Continue'
Set-Location (Split-Path -Parent $PSScriptRoot)
$missing = 0
function Report([string]$state, [string]$what, [string]$detail) {
    Write-Host ('{0,-6} {1,-28} {2}' -f $state, $what, $detail)
    if ($state -eq 'FALTA') { $script:missing++ }
}
function VersionAtLeast([string]$text, [int]$maj, [int]$min) {
    if ($text -match '(\d+)\.(\d+)') { return ([int]$Matches[1] -gt $maj) -or ([int]$Matches[1] -eq $maj -and [int]$Matches[2] -ge $min) }
    return $false
}

# Python: se prefiere el entorno virtual del repositorio (.venv) para la IA.
$py = if (Test-Path .venv/Scripts/python.exe) { '.venv/Scripts/python.exe' } elseif (Get-Command python -ErrorAction SilentlyContinue) { 'python' } else { $null }
if ($py) {
    $v = (& $py -c "import sys;print('%d.%d.%d' % sys.version_info[:3])") 2>$null
    if (VersionAtLeast $v 3 12) { Report 'OK' 'Python >= 3.12' "$v ($py)" } else { Report 'FALTA' 'Python >= 3.12' "encontrado $v" }
    if ($v -notmatch '^3\.12\.') { Report 'AVISO' 'Python 3.12 para IA' "la IA se valido con 3.12; encontrado $v" }
    foreach ($mod in @('numpy', 'cv2')) {
        $mv = (& $py -c "import $mod;print($mod.__version__)") 2>$null
        if ($LASTEXITCODE -eq 0) { Report 'OK' "modulo $mod" $mv } else { Report 'FALTA' "modulo $mod" 'pip install -r requirements.txt (en .venv)' }
    }
} else { Report 'FALTA' 'Python >= 3.12' 'no encontrado' }

# Java: javac debe aceptar --release 21.
if (Get-Command javac -ErrorAction SilentlyContinue) {
    $jv = (& javac -version 2>&1) -join ' '
    $tmp = Join-Path ([IO.Path]::GetTempPath()) ('sentinel-rel21-' + [guid]::NewGuid().ToString('N'))
    New-Item -ItemType Directory $tmp | Out-Null
    Set-Content -Path (Join-Path $tmp 'R.java') -Value 'class R {}' -Encoding ascii
    & javac --release 21 -d $tmp (Join-Path $tmp 'R.java') 2>$null
    if ($LASTEXITCODE -eq 0) { Report 'OK' 'javac --release 21' $jv } else { Report 'FALTA' 'javac --release 21' "$jv no admite release 21 (instalar JDK >= 21)" }
    Remove-Item -Recurse -Force $tmp
} else { Report 'FALTA' 'javac --release 21' 'JDK no encontrado' }
if (Test-Path build/java/Node.class) { Report 'OK' 'build/java' 'compilado' } else { Report 'AVISO' 'build/java' 'ejecutar nodes/java/build.ps1' }

# Go >= 1.23 (biblioteca estandar únicamente).
if (Get-Command go -ErrorAction SilentlyContinue) {
    $gv = (& go version) -join ' '
    if ($gv -match 'go(\d+\.\d+)' -and (VersionAtLeast $Matches[1] 1 23)) { Report 'OK' 'Go >= 1.23' $gv } else { Report 'FALTA' 'Go >= 1.23' $gv }
} else { Report 'FALTA' 'Go >= 1.23' 'no encontrado (https://go.dev/dl, instalacion manual)' }

if (Get-Command git -ErrorAction SilentlyContinue) { Report 'OK' 'git' ((& git --version) -join ' ') } else { Report 'AVISO' 'git' 'no encontrado' }

# Configuración local (opcional) y puertos del proyecto.
if ($Config -and $py) {
    $out = & $py -m nodes.python.config dump-local $Config 2>&1
    if ($LASTEXITCODE -eq 0) { Report 'OK' 'configuracion local' (($out | Select-Object -First 3) -join ' | ') } else { Report 'FALTA' 'configuracion local' ($out -join ' ') }
}
$ports = @(9101..9103) + @(9201..9204) + @(9301..9304) + @(9401..9404) + @(9501..9504) + @(9601..9603) + @(8080)
$busy = @(Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue | Where-Object { $ports -contains $_.LocalPort } |
        ForEach-Object { '{0} (pid {1})' -f $_.LocalPort, $_.OwningProcess } | Sort-Object -Unique)
if ($busy.Count -eq 0) { Report 'OK' 'puertos del proyecto' 'libres (91xx-96xx, 8080)' } else { Report 'AVISO' 'puertos ocupados' ($busy -join ', ') }

$profiles = @(Get-NetConnectionProfile -ErrorAction SilentlyContinue | ForEach-Object { '{0}={1}' -f $_.InterfaceAlias, $_.NetworkCategory })
if ($profiles) { Report 'INFO' 'perfiles de red' ($profiles -join ', ') }
Write-Host 'Nota: este script no instala nada ni modifica el firewall; abrir puertos es una accion manual documentada.'
if ($missing -gt 0) { Write-Host "Faltan $missing requisitos."; exit 1 }
Write-Host 'Entorno completo.'
exit 0
