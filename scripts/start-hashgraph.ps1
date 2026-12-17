# Ejecutamos con el int?rprete configurado, sin instalar dependencias.
$pythonBin = if ($env:SENTINEL_PYTHON) { $env:SENTINEL_PYTHON } else { "python" }
Set-Location (Split-Path -Parent $PSScriptRoot)
& $pythonBin scripts/hashgraph_control.py @args
exit $LASTEXITCODE
