# Ejecutamos con Python sin instalar dependencias.
$pythonBin = if ($env:SENTINEL_PYTHON) { $env:SENTINEL_PYTHON } else { "python" }
Set-Location (Split-Path -Parent $PSScriptRoot)
& $pythonBin -m ai.training.coordinator @args
exit $LASTEXITCODE
