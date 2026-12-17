#!/usr/bin/env sh
# Verificación reproducible de la Fase I en Ubuntu: compila y ejecuta todas las pruebas de interoperabilidad.
# Uso: sh scripts/verify-phase1.sh   Cada paso imprime PASS, FAIL o PENDING (herramienta ausente). No instala nada.
cd "$(dirname "$0")/.." || exit 1
if [ -x .venv/bin/python ]; then py=$(pwd)/.venv/bin/python; else py=python3; fi
summary=""
step() { name=$1; shift; echo "==> $name"; if "$@"; then st=PASS; else st=FAIL; fi; summary="$summary$st|$name
"; }
pending() { echo "==> $1"; echo "PENDING: $2"; summary="${summary}PENDING|$1
"; }
gofmt_clean() { out=$(gofmt -l nodes/go); [ -z "$out" ] || { echo "$out"; return 1; }; }

step 'java: compilación y suite completa' sh nodes/java/build.sh --test
step 'oráculo v0.2 (148 vectores)' "$py" common/test-vectors/v02-draft/oracle_v02.py
step 'python: unittest (unitarias + cruzadas)' "$py" -m unittest discover -s tests -t .
if command -v go >/dev/null 2>&1; then
    step 'go: gofmt' gofmt_clean
    step 'go: vet' go vet ./...
    step 'go: test' go test ./...
    if [ "$(go env CGO_ENABLED)" = 1 ] && command -v gcc >/dev/null 2>&1; then step 'go: test -race' go test -race ./...
    else pending 'go: test -race' 'requiere CGO_ENABLED=1 y gcc'; fi
else
    for n in 'go: gofmt' 'go: vet' 'go: test' 'go: test -race'; do pending "$n" 'Go no instalado'; done
fi

# Smoke test original (tests/smoke.py sin cambios); solo se detienen los procesos iniciados aquí.
pids=""
"$py" nodes/python/node.py --host 127.0.0.1 --port 9101 & pids="$pids $!"
java -cp build/java Node 127.0.0.1 9102 & pids="$pids $!"
targets="127.0.0.1:9101 127.0.0.1:9102"
if command -v go >/dev/null 2>&1 && go build -o build/go/node ./nodes/go; then
    build/go/node -host 127.0.0.1 -port 9103 & pids="$pids $!"
    targets="$targets 127.0.0.1:9103"
fi
sleep 3
# shellcheck disable=SC2086
step "smoke.py original: $targets" "$py" tests/smoke.py --targets $targets
# shellcheck disable=SC2086
kill $pids 2>/dev/null
wait 2>/dev/null

echo
echo 'RESUMEN FASE I'
printf '%s' "$summary" | awk -F'|' '{printf "%-8s %s\n", $1, $2}'
case "$summary" in *FAIL\|*) exit 1;; esac
exit 0
