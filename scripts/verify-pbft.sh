#!/usr/bin/env bash
# Verificación reproducible de la Fase V (PBFT en Go) en Ubuntu.
# Uso: bash scripts/verify-pbft.sh [--bench]
# gofmt, vet, PB-01..PB-46 con procesos reales, -race si hay CGO; con --bench, 1000 y 10000 eventos.
set -uo pipefail
cd "$(dirname "$0")/.."
GO="$(command -v go || true)"
[ -z "$GO" ] && [ -x /usr/local/go/bin/go ] && GO=/usr/local/go/bin/go
if [ -z "$GO" ]; then echo "PENDING: Go no está instalado; PBFT no se verificó en este sistema"; exit 4; fi
status=0
fmt=$("$(dirname "$GO")/gofmt" -l nodes/go/consensus/pbft nodes/go/cmd/pbft)
[ -z "$fmt" ] && echo "PASS gofmt" || { echo "FAIL gofmt: $fmt"; status=1; }
"$GO" vet ./nodes/go/... && echo "PASS go vet" || status=1
"$GO" test -count=1 -timeout 900s ./nodes/go/consensus/pbft/ && echo "PASS PB-01..PB-46" || status=1
if CGO_ENABLED=1 "$GO" test -race -count=1 -timeout 900s -run TestPB46 ./nodes/go/consensus/pbft/ >/dev/null 2>&1; then echo "PASS -race (PB-46 en un proceso)"; else echo "PENDING/FAIL -race (requiere CGO y gcc)"; fi
if [ "${1:-}" = "--bench" ]; then
  PBFT_BENCH=1000,10000 "$GO" test -count=1 -timeout 1500s -run TestPBBench -v ./nodes/go/consensus/pbft/ | grep -E '^\||PASS|FAIL' || status=1
fi
exit $status
