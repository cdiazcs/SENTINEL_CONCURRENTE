# Ejecutamos visión con el intérprete configurado, sin instalar dependencias.
$pythonBin = if ($env:SENTINEL_PYTHON) { $env:SENTINEL_PYTHON } else { "python" }
Set-Location (Split-Path -Parent $PSScriptRoot)
& $pythonBin -m unittest tests.python.test_vision tests.python.test_vision_storage tests.integration.test_vision -v @args
exit $LASTEXITCODE
