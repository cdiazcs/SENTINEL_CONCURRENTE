# Compila el nodo Java de SENTINEL-D con la biblioteca estándar (javac --release 21).
#
# Uso (desde cualquier carpeta):
#   powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1            # compila build/java
#   powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test      # compila y ejecuta todas las pruebas
#   powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test -Filter interop
#
# Salidas (ignoradas por git): build/java, build/java-test, build/test-reports, build/test-logs
param(
    [switch]$Test,
    [string]$Filter = ""
)
$ErrorActionPreference = 'Stop'

$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
Push-Location $root
try {
    # Rutas relativas con '/' (sin espacios): evita problemas de comillas en el archivo @argumentos de javac.
    function Get-Sources([string]$dir) {
        Get-ChildItem -Path $dir -Recurse -File -Filter *.java |
            ForEach-Object { (Resolve-Path -Relative $_.FullName) -replace '\\', '/' -replace '^\./', '' }
    }

    New-Item -ItemType Directory -Force -Path build | Out-Null
    if (Test-Path build/java) { Remove-Item -Recurse -Force build/java }

    $main = @('nodes/java/Node.java', 'nodes/java/Client.java') + @(Get-Sources 'nodes/java/src')
    Set-Content -Path build/java-sources.txt -Value $main -Encoding ascii
    Write-Host "javac --release 21: $($main.Count) archivos -> build/java"
    & javac --release 21 -encoding UTF-8 -Xlint:all,-serial -d build/java '@build/java-sources.txt'
    if ($LASTEXITCODE -ne 0) { throw "Falló la compilación del código principal" }

    if ($Test) {
        if (Test-Path build/java-test) { Remove-Item -Recurse -Force build/java-test }
        $tests = @(Get-Sources 'nodes/java/test')
        Set-Content -Path build/java-test-sources.txt -Value $tests -Encoding ascii
        Write-Host "javac --release 21: $($tests.Count) archivos de prueba -> build/java-test"
        & javac --release 21 -encoding UTF-8 -Xlint:all,-serial -cp build/java -d build/java-test '@build/java-test-sources.txt'
        if ($LASTEXITCODE -ne 0) { throw "Falló la compilación de las pruebas" }

        $cp = "build/java" + [IO.Path]::PathSeparator + "build/java-test"
        if ($Filter) { & java -cp $cp sentinel.AllTests $Filter } else { & java -cp $cp sentinel.AllTests }
        exit $LASTEXITCODE
    }
    Write-Host "OK. Ejecutar: java -cp build/java Node 127.0.0.1 9102"
}
finally {
    Pop-Location
}
