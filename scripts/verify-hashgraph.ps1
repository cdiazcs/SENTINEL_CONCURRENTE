# Ejecutamos con el int?rprete configurado, sin instalar dependencias.
$pythonBin = if ($env:SENTINEL_PYTHON) { $env:SENTINEL_PYTHON } else { "python" }
Set-Location (Split-Path -Parent $PSScriptRoot)
& $pythonBin -m unittest tests.python.test_hashgraph tests.python.test_hashgraph_legacy tests.integration.test_hashgraph -v @args
exit $LASTEXITCODE
