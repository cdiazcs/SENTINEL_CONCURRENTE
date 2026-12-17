# Ejecutamos visión con el intérprete configurado, sin instalar dependencias.
$pythonBin = if ($env:SENTINEL_PYTHON) { $env:SENTINEL_PYTHON } else { "python" }
Set-Location (Split-Path -Parent $PSScriptRoot)
& $pythonBin -m ai.vision.server @args
exit $LASTEXITCODE
