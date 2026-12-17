#!/usr/bin/env sh
# Compila el nodo Java de SENTINEL-D con la biblioteca estándar (javac --release 21).
#
# Uso (desde cualquier carpeta):
#   sh nodes/java/build.sh                 # compila build/java
#   sh nodes/java/build.sh --test          # compila y ejecuta todas las pruebas
#   sh nodes/java/build.sh --test interop  # solo las pruebas cuyo id/suite/nombre contenga "interop"
#
# Salidas (ignoradas por git): build/java, build/java-test, build/test-reports, build/test-logs
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$ROOT"

# Separador de classpath: ':' en Linux/macOS, ';' si el java es de Windows (Git Bash, MSYS, Cygwin).
case "$(uname -s)" in
    MINGW*|MSYS*|CYGWIN*) SEP=';' ;;
    *) SEP=':' ;;
esac

mkdir -p build
rm -rf build/java
{ echo nodes/java/Node.java; echo nodes/java/Client.java; find nodes/java/src -name '*.java' | sort; } > build/java-sources.txt
echo "javac --release 21: $(wc -l < build/java-sources.txt | tr -d ' ') archivos -> build/java"
javac --release 21 -encoding UTF-8 -Xlint:all,-serial -d build/java @build/java-sources.txt

if [ "${1:-}" = "--test" ]; then
    rm -rf build/java-test
    find nodes/java/test -name '*.java' | sort > build/java-test-sources.txt
    echo "javac --release 21: $(wc -l < build/java-test-sources.txt | tr -d ' ') archivos de prueba -> build/java-test"
    javac --release 21 -encoding UTF-8 -Xlint:all,-serial -cp build/java -d build/java-test @build/java-test-sources.txt
    if [ -n "${2:-}" ]; then
        exec java -cp "build/java${SEP}build/java-test" sentinel.AllTests "$2"
    fi
    exec java -cp "build/java${SEP}build/java-test" sentinel.AllTests
fi
echo "OK. Ejecutar: java -cp build/java Node 127.0.0.1 9102"
