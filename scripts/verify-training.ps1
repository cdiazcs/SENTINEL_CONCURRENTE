# Ejecutamos con Python sin instalar dependencias.
$pythonBin = if ($env:SENTINEL_PYTHON) { $env:SENTINEL_PYTHON } else { "python" }
Set-Location (Split-Path -Parent $PSScriptRoot)
& $pythonBin -m unittest tests.python.test_training tests.integration.test_training -v @args
exit $LASTEXITCODE
